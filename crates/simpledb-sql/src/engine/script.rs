use super::*;
use crate::parser::MAX_BATCH_STATEMENTS;

type Receipt = (
    Vec<ColumnMeta>,
    Vec<Vec<serde_json::Value>>,
    u64,
    Option<u64>,
    bool,
);

helpers! {
    fn write_receipt(key: String, fp: &str) -> OutIdem => {
        let h = fp.to_owned();
        Some((key, Box::new(move |o: &ExecutionOutput| {
            let b = (&o.columns, &o.rows, o.rows_affected, o.last_insert_id, o.executed_ddl);
            serde_json::to_vec(&step_env(h, b)).expect("serializable SQL response").into()
        })))
    };
    fn replay_write(raw: &[u8], lsn: Lsn, fp: &str) -> DbResult<ExecutionOutput> => {
        let env: IdemEnvelope<Receipt> = serde_json::from_slice(raw)
            .map_err(|_| E::Corruption("invalid SQL script receipt".into()))?;
        let reuse = "Idempotency-Key reused with different request payload or privileges";
        ret!(err !env.script_step || env.h != fp => E::SemanticError(reuse.into()));
        let (cols, rows, affected, last_id, executed_ddl) = env.b;
        let mut out = ExecutionOutput::affected(affected, last_id, lsn);
        (out.columns, out.executed_ddl) = (cols, executed_ddl);
        let dec = |r: &Vec<_>| r.iter().map(Datum::try_from_response_json).collect();
        out.rows = rows.iter().map(dec).collect::<DbResult<_>>()?;
        Ok(out)
    };
}
impl SqlEngine {
    m_fns! { self;
    @f pub async fn execute_script(
        tenant: &TenantContext, opts: QueryRequestOpts, parts: &[&str], params: &[Datum],
        fingerprint: Option<&str>, output: &mut ExecutionOutput
    ) -> DbResult<()> => {
        let mut opts = opts;
        let (sid, sto) = (opts.session_id.take(), clamp_to(tenant, opts.timeout_ms, None));
        self.with_session_to(tenant, sid, sto, async move {
            let lim_e = E::QueryLimitExceeded("too many SQL statements".into());
            ret!(err parts.len() > MAX_BATCH_STATEMENTS => lim_e);
            let to = clamp_to(tenant, opts.timeout_ms, None);
            let qos = QueryQos::new(tenant, to, self.tenant_mem_counter(tenant.tenant_id));
            let (key, mut writes, mut cursor) = (opts.idempotency_key.take(), 0usize, 0usize);
            for sql in parts {
                qos.check_deadline()?;
                let mut plan = self.parse_cached(sql)?;
                let ok_k = matches!(plan.1, Sk::ReadOnly | Sk::Write | Sk::Ddl | Sk::UseDatabase);
                let bad_m = "send prepared statements and transaction control separately";
                ret!(err !ok_k => E::Unsupported(bad_m.into()));
                if !params.is_empty() && plan.0.extended.is_none() {
                    let mut parsed = plan.0.clone();
                    for stmt in &mut parsed.statements {
                        crate::expr::bind_params(stmt, params, &mut cursor)?;
                    }
                    plan = Arc::new(CachedPlan(parsed, plan.1, None));
                }
                let (mut idem, mut replay) = (None, None);
                let rcpt = matches!(plan.1, Sk::Write | Sk::Ddl) && !is_table_lock(&plan);
                if rcpt && opts.tx_id.is_none() && let (Some(k), Some(fp)) = (&key, fingerprint) {
                    let step = format!("script:{writes}:{k}");
                    writes += 1;
                    let tid = tenant.tenant_id;
                    match self.txn.lookup_idempotency_with_lsn(tid, &step).await? {
                        Some((raw, lsn)) => replay = Some(replay_write(&raw, lsn, fp)?),
                        None => idem = write_receipt(step, fp),
                    }
                }
                let rem = remaining_time(qos.deadline)?;
                opts.timeout_ms = Some((rem.as_millis() as u64).max(1));
                let out = match replay {
                    Some(out) => out,
                    None => {
                        let f = self.execute_plan_with_idem(tenant, opts.clone(), plan, &[], idem);
                        Box::pin(f).await?
                    }
                };
                if out.executed_ddl { (opts.tx_id, output.executed_ddl) = (None, true); }
                if let Some(db) = &out.new_database {
                    opts.database.clone_from(db);
                    output.new_database = Some(db.clone());
                }
                output.lsn = output.lsn.max(out.lsn);
                output.rows_affected = output.rows_affected.saturating_add(out.rows_affected);
                output.last_insert_id = out.last_insert_id.or(output.last_insert_id);
                qos.try_alloc(out_mem_bytes(&out, true))?;
                output.results.push(out);
            }
            Ok(())
        }).await
    };
    }
}
