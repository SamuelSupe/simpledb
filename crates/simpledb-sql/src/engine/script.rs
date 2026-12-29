use super::*;
use crate::parser::MAX_BATCH_STATEMENTS;
type Receipt = (Vec<ColumnMeta>, Vec<Vec<serde_json::Value>>, u64, Option<u64>, bool);
helpers! {
    fn write_receipt(key: String, fp: &str) -> OutIdem => {
        let h = fp.to_owned(); Some((key, Box::new(move |o: &ExecutionOutput| {
            let b = (&o.columns, &o.rows, o.rows_affected, o.last_insert_id, o.executed_ddl);
            serde_json::to_vec(&step_env(h, b)).expect("serializable SQL response").into()
        })))
    };
    fn replay_write(raw: &[u8], lsn: Lsn, fp: &str) -> DbResult<ExecutionOutput> => {
        let env: IdemEnvelope<Receipt> = serde_json::from_slice(raw).map_err(|_| E::Corruption("invalid SQL script receipt".into()))?;
        let reuse = "Idempotency-Key reused with different request payload or privileges";
        ret!(err !env.script_step || env.h != fp => E::SemanticError(reuse.into())); let (cols, rows, affected, last_id, executed_ddl) = env.b;
        let mut out = ExecutionOutput::affected(affected, last_id, lsn); (out.columns, out.executed_ddl) = (cols, executed_ddl);
        let dec = |r: &Vec<_>| r.iter().map(Datum::try_from_response_json).collect(); out.rows = rows.iter().map(dec).collect::<DbResult<_>>()?;
        Ok(out)
    };
}
impl SqlEngine {
    m_fns! { self; @f pub async fn execute_script(
        tenant: &TenantContext, opts: QueryRequestOpts, parts: &[&str], params: &[Datum], fingerprint: Option<&str>, output: &mut ExecutionOutput
    ) -> DbResult<()> => {
        let mut opts = opts; let (sid, sto) = (opts.session_id.take(), clamp_to(tenant, opts.timeout_ms, None));
        self.with_session_to(tenant, sid, sto, SCRIPT_ROW_COUNT.scope(Arc::new(AtomicI64::new(-1)), crate::qos::SCRIPT_LAST_INSERT_ID.scope(Arc::new(AtomicU64::new(0)), async move {
            let lim_e = E::QueryLimitExceeded("too many SQL statements".into()); ret!(err parts.len() > MAX_BATCH_STATEMENTS => lim_e);
            let to = clamp_to(tenant, opts.timeout_ms, None); let qos = QueryQos::new_with_global(tenant, to, self.tenant_mem_counter(tenant.tenant_id), self.global_mem_budget());
            let (key, mut writes, mut cursor) = (opts.idempotency_key.take(), 0usize, 0usize);
            let external_tx = opts.tx_id.is_some();
            let mut script_tx: Option<TxId> = None;
            let run_res: DbResult<()> = async {
                for sql in parts {
                    qos.check_deadline()?; let mut plan = self.parse_cached(sql)?;
                    match plan.1 {
                        Sk::TxBegin { read_only } => {
                            ret!(err external_tx => E::Unsupported("cannot BEGIN inside an externally managed transaction".into()));
                            ret!(err opts.require_read_only && !read_only => E::ReadOnly);
                            if let Some(prev) = script_tx.take() {
                                opts.tx_id = None;
                                let lsn = self.txn.commit(tenant.tenant_id, prev, opts.durability, None).await?;
                                output.lsn = output.lsn.max(lsn);
                            }
                            let (tok, rts) = self.txn.begin(tenant, IsolationLevel::RepeatableRead, read_only)?;
                            script_tx = Some(tok.tx_id);
                            opts.tx_id = Some(tok.tx_id);
                            output.lsn = output.lsn.max(rts);
                            output.results.push(ExecutionOutput::empty_ok(rts));
                            continue;
                        }
                        Sk::TxCommit => {
                            ret!(err external_tx => E::Unsupported("cannot COMMIT an externally managed transaction inside a script".into()));
                            let out = if let Some(tx_id) = script_tx.take() {
                                opts.tx_id = None;
                                let lsn = self.txn.commit(tenant.tenant_id, tx_id, opts.durability, None).await?;
                                output.lsn = output.lsn.max(lsn);
                                ExecutionOutput::empty_ok(lsn)
                            } else {
                                self.empty_ok()
                            };
                            output.results.push(out);
                            continue;
                        }
                        Sk::TxRollback => {
                            ret!(err external_tx => E::Unsupported("cannot ROLLBACK an externally managed transaction inside a script".into()));
                            if let Some(tx_id) = script_tx.take() {
                                opts.tx_id = None;
                                let _ = self.txn.rollback(tenant.tenant_id, tx_id).await;
                            }
                            output.results.push(self.empty_ok());
                            continue;
                        }
                        Sk::Prepared => {
                            let step_params: &[Datum] = if cursor <= params.len() { &params[cursor..] } else { &[] };
                            let disp = self.dispatch_prep(tenant, &opts.database, opts.as_of_lsn.is_some(), &plan, step_params)?;
                            let rem = remaining_time(qos.deadline)?; opts.timeout_ms = Some((rem.as_millis() as u64).max(1));
                            let out = match disp {
                                Some(None) => self.empty_ok(),
                                Some(Some((e, b))) => Box::pin(self.execute_prepared_entry_with_idem(tenant, opts.clone(), e, &b, None)).await?,
                                None => self.empty_ok(),
                            };
                            output.lsn = output.lsn.max(out.lsn);
                            output.rows_affected = output.rows_affected.saturating_add(out.rows_affected);
                            output.last_insert_id = out.last_insert_id.or(output.last_insert_id);
                            qos.try_alloc(out_mem_bytes(&out, true))?;
                            output.results.push(out);
                            continue;
                        }
                        Sk::ReadOnly | Sk::Write | Sk::Ddl | Sk::UseDatabase => {}
                    }
                    if !params.is_empty() && plan.0.extended.is_none() && plan.0.extra_command.is_none() {
                        let mut parsed = plan.0.clone(); for stmt in &mut parsed.statements { crate::expr::bind_params(stmt, params, &mut cursor)?; }
                        plan = Arc::new(CachedPlan(parsed, plan.1, None, None));
                    }
                    let is_temp_ddl = matches!(plan.0.statements.first(), Some(St::CreateTable(ct)) if ct.temporary)
                        || matches!(plan.0.statements.first(), Some(St::Drop { object_type: sqlparser::ast::ObjectType::Table, temporary: true, .. }));
                    let (mut idem, mut replay) = (None, None); let rcpt = matches!(plan.1, Sk::Write | Sk::Ddl) && !is_table_lock(&plan);
                    if rcpt && opts.tx_id.is_none() && let (Some(k), Some(fp)) = (&key, fingerprint) {
                        let step = format!("script:{writes}:{k}"); writes += 1;
                        let tid = tenant.tenant_id; match self.txn.lookup_idempotency_with_lsn(tid, &step).await? {
                            Some((raw, lsn)) => replay = Some(replay_write(&raw, lsn, fp)?), None => idem = write_receipt(step, fp),
                        }
                    }
                    let rem = remaining_time(qos.deadline)?; opts.timeout_ms = Some((rem.as_millis() as u64).max(1)); let out = match replay {
                        Some(out) => out, None => { let f = self.execute_plan_with_idem(tenant, opts.clone(), plan, &[], idem, sql); Box::pin(f).await? }
                    }; if out.executed_ddl && !is_temp_ddl { (opts.tx_id, script_tx, output.executed_ddl) = (None, None, true); }
                    else if out.executed_ddl { output.executed_ddl = true; }
                    if let Some(db) = &out.new_database { opts.database.clone_from(db); output.new_database = Some(db.clone()); }
                    output.lsn = output.lsn.max(out.lsn); output.rows_affected = output.rows_affected.saturating_add(out.rows_affected);
                    output.last_insert_id = out.last_insert_id.or(output.last_insert_id); qos.try_alloc(out_mem_bytes(&out, true))?;
                    output.results.push(out);
                }
                Ok(())
            }.await;
            if let Some(tx_id) = script_tx.take() {
                let _ = self.txn.rollback(tenant.tenant_id, tx_id).await;
            }
            run_res
        }))).await
    }; }
}
