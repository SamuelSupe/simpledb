use super::{CachedPlan, IdemEnvelope, OutIdem, QueryRequestOpts, SqlEngine};
use crate::parser::{MAX_BATCH_STATEMENTS, StatementKind};
use crate::{ExecutionOutput, QueryQos};
use simpledb_common::{ColumnMeta, Datum, DbError, DbResult, Lsn, TenantContext};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Record each committed write in its own transaction. A retry must not run an
// earlier INSERT again if a later statement failed or the connection closed.
fn write_receipt(key: String, fingerprint: &str) -> OutIdem {
    let hash = fingerprint.to_owned();
    Some((
        key,
        Box::new(move |out| {
            serde_json::to_vec(&IdemEnvelope {
                h: hash,
                b: (
                    &out.columns,
                    &out.rows,
                    out.rows_affected,
                    out.last_insert_id,
                ),
                script_step: true,
            })
            .expect("serializable SQL response")
            .into()
        }),
    ))
}

fn replay_write(raw: &[u8], lsn: Lsn, fingerprint: &str) -> DbResult<ExecutionOutput> {
    type Receipt = (
        Vec<ColumnMeta>,
        Vec<Vec<serde_json::Value>>,
        u64,
        Option<u64>,
    );
    let receipt: IdemEnvelope<Receipt> = serde_json::from_slice(raw)
        .map_err(|_| DbError::Corruption("invalid SQL script receipt".into()))?;
    if !receipt.script_step || receipt.h != fingerprint {
        return Err(DbError::SemanticError(
            "Idempotency-Key reused with different request payload or privileges".into(),
        ));
    }
    let (columns, rows, affected, last_id) = receipt.b;
    let mut out = ExecutionOutput::affected(affected, last_id, lsn);
    out.columns = columns;
    out.rows = rows
        .iter()
        .map(|row| row.iter().map(Datum::try_from_response_json).collect())
        .collect::<DbResult<_>>()?;
    Ok(out)
}

impl SqlEngine {
    /// Execute a request in order, under one session and one timeout and memory
    /// budget. On failure the caller can audit the completed prefix and report its
    /// LSN. When supplied, the fingerprint and locked key identify the whole script.
    pub async fn execute_script(
        &self,
        tenant: &TenantContext,
        mut opts: QueryRequestOpts,
        parts: &[&str],
        params: &[Datum],
        fingerprint: Option<&str>,
        output: &mut ExecutionOutput,
    ) -> DbResult<()> {
        let sid = opts.session_id.take();
        self.with_session(tenant, sid, async move {
            if parts.len() > MAX_BATCH_STATEMENTS {
                return Err(DbError::QueryLimitExceeded(
                    "too many SQL statements".into(),
                ));
            }
            let max_ms = tenant.quota.max_query_timeout_ms.max(1);
            let timeout = opts
                .timeout_ms
                .filter(|&v| v > 0)
                .unwrap_or(max_ms)
                .min(max_ms);
            let qos = QueryQos::new(
                tenant,
                Duration::from_millis(timeout),
                self.tenant_mem_counter(tenant.tenant_id),
            );
            let key = opts.idempotency_key.take();
            let mut writes = 0;
            let mut cursor = 0;
            for sql in parts {
                qos.check_deadline()?;
                let mut plan = self.parse_cached(sql)?;
                if matches!(
                    plan.kind,
                    StatementKind::Prepared
                        | StatementKind::TxBegin { .. }
                        | StatementKind::TxCommit
                        | StatementKind::TxRollback
                ) {
                    return Err(DbError::Unsupported(
                        "send prepared statements and transaction control separately".into(),
                    ));
                }
                // Bind a private AST. The cached template has statement-local
                // offsets, whereas '?' advances across the entire request.
                if !params.is_empty() && plan.parsed.extended.is_none() {
                    let mut parsed = plan.parsed.clone();
                    for stmt in &mut parsed.statements {
                        crate::expr::bind_params(stmt, params, &mut cursor)?;
                    }
                    plan = Arc::new(CachedPlan {
                        parsed,
                        kind: plan.kind,
                        fast_read: None,
                    });
                }
                let mut idem = None;
                let mut replay = None;
                if matches!(plan.kind, StatementKind::Write | StatementKind::Ddl)
                    && opts.tx_id.is_none()
                    && let (Some(key), Some(hash)) = (&key, fingerprint)
                {
                    let step = if writes == 0 {
                        key.clone()
                    } else {
                        format!("script:{writes}:{key}")
                    };
                    writes += 1;
                    if let Some((raw, lsn)) = self
                        .txn_mgr
                        .lookup_idempotency_with_lsn(tenant.tenant_id, &step)
                        .await?
                    {
                        replay = Some(replay_write(&raw, lsn, hash)?);
                    } else {
                        idem = write_receipt(step, hash);
                    }
                }
                let remaining = qos.deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(DbError::QueryLimitExceeded(
                        "query execution timeout exceeded".into(),
                    ));
                }
                opts.timeout_ms = Some((remaining.as_millis() as u64).max(1));
                let out = match replay {
                    Some(out) => out,
                    None => {
                        Box::pin(self.execute_plan_with_idem(tenant, opts.clone(), plan, &[], idem))
                            .await?
                    }
                };
                if out.executed_ddl {
                    // Single-statement DDL commits an interactive transaction.
                    opts.tx_id = None;
                    output.executed_ddl = true;
                }
                if let Some(db) = &out.new_database {
                    opts.database.clone_from(db);
                    output.new_database = Some(db.clone());
                }
                output.lsn = output.lsn.max(out.lsn);
                output.rows_affected = output.rows_affected.saturating_add(out.rows_affected);
                output.last_insert_id = out.last_insert_id.or(output.last_insert_id);
                let bytes = out
                    .rows
                    .iter()
                    .map(|r| crate::qos::approx_row_bytes(r))
                    .sum::<u64>();
                let metadata = out
                    .columns
                    .iter()
                    .map(|c| c.name.len() + c.data_type.len() + std::mem::size_of::<ColumnMeta>())
                    .sum::<usize>();
                qos.try_alloc(
                    bytes
                        .saturating_add((metadata + std::mem::size_of::<ExecutionOutput>()) as u64),
                )?;
                output.results.push(out);
            }
            Ok(())
        })
        .await
    }
}
