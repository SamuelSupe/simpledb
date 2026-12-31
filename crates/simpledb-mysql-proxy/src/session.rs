use crate::ServerCtx;
use crate::auth::{AuthenticatedIdentity, MysqlStream, perform_change_user, perform_handshake};
use crate::config::{ProxyError as E, ProxyResult as Res, ProxyTraceCtx, ensure};
use crate::interceptor::{
    LoadColTarget, ProxyAction as A, SessionVars, UP_COMMIT, UP_DDL, UP_NO_BATCH, UP_RO, UP_SESS,
    UP_TX, classify_statement_ext, count_placeholders_ext, has_last_insert_id_hint,
    is_cursor_eligible_upstream_ext, is_select_write_ext, parse_delimited_chunk_slice,
    parse_load_data_local, parse_show_vars_like, parse_show_warnings_limit, parse_tx_begin,
    parse_tx_begin_ex, parse_use, split_sql_statements_ext, sql_like_ci,
    substitute_load_set_expr, validate_ddl_syntax_ext, validate_prepared_sql_ext,
};
use crate::protocol::*;
use crate::upstream::{
    AuthMeResp, BeginTxResp, CommitTxResp, EndpointUrls, PROXY_TRACEPARENT, QueryReq, RespMeta,
    SessionConfigReq, SessionResp, StreamCursorReader, UpstreamClient,
    UpstreamQueryResult as UpRes, dur_s,
};
use bytes::{Buf as _, BytesMut};
use simpledb_common::observability::extract_sqlcommenter_traceparent;
use reqwest::Method;
use serde::Serialize;
use simpledb_common::{
    ColumnMeta, Datum as D, Durability as Dur, IsolationLevel as Iso, Lsn, ReadPreference,
    SqlWarning, TimeZoneSpec,
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, atomic::{AtomicUsize, Ordering::{AcqRel, Acquire, Relaxed}}},
    time::{Duration, Instant},
};
use tokio::{net::TcpStream, sync::watch};
use uuid::Uuid;

const MAX_BATCH: usize = 512;
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(3);

fn u32_le(b: &[u8]) -> Res<u32> {
    let s = b.get(0..4).ok_or_else(|| E::proto("truncated"))?;
    Ok(u32::from_le_bytes(s.try_into().unwrap()))
}
fn utf8(b: &[u8]) -> Res<&str> {
    std::str::from_utf8(b).map_err(|_| E::syntax("invalid UTF-8"))
}

/// Escape a string for safe interpolation inside a MySQL single-quoted literal (handles `\`, `'`, NUL, CR, LF).
pub(crate) fn escape_mysql_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            '\0' => out.push_str("\\0"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

fn is_valid_sql_mode(s: &str) -> bool {
    s.len() <= 256
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b',' | b' ' | b'\t'))
}

struct ConnActiveGuard(Arc<ServerCtx>);
impl Drop for ConnActiveGuard {
    fn drop(&mut self) {
        self.0.metrics.sub(1, 1);
    }
}

enum CursorSource {
    Stream(Box<StreamCursorReader>),
    Buffered { rows: Vec<Vec<D>>, pos: usize },
}

fn resolve_proxy_hostname(listen: SocketAddr) -> String {
    if let Ok(h) = std::env::var("HOSTNAME")
        && !h.trim().is_empty()
    {
        return h.trim().to_owned();
    }
    if let Ok(h) = std::fs::read_to_string("/etc/hostname")
        && !h.trim().is_empty()
    {
        return h.trim().to_owned();
    }
    let ip = listen.ip();
    if !ip.is_unspecified() {
        ip.to_string()
    } else {
        "localhost".into()
    }
}

/// F-08: RAII guard releasing buffered cursor memory from the global proxy counter on drop.
struct BufferedCursorMemGuard {
    global: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for BufferedCursorMemGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let b = self.bytes;
            self.bytes = 0;
            let _ = self.global.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(b)));
        }
    }
}

fn approx_cursor_rows_bytes(rows: &[Vec<D>]) -> usize {
    let slot = std::mem::size_of::<D>();
    rows.iter().fold(64usize, |acc, r| {
        let row_b = r.iter().fold(
            32usize.saturating_add(r.len().saturating_mul(slot)),
            |n, d| match d {
                D::String(s) | D::Enum(_, s) => n.saturating_add(s.len()),
                D::Bytes(b) => n.saturating_add(b.len()),
                D::Jsonb(j) => n.saturating_add(j.as_bytes().len()),
                D::WideDecimal(w) => n.saturating_add((w.digits() as usize / 2).saturating_add(16)),
                _ => n,
            },
        );
        acc.saturating_add(row_b)
    })
}

struct StmtCursor {
    defs: Vec<ColTy>,
    source: CursorSource,
    exhausted: bool,
    warnings_count: u16,
    last_active: Instant,
    buffered_bytes: usize,
    _global_mem: Option<BufferedCursorMemGuard>,
}

struct PreparedStmt(
    Arc<(String, A, Option<simpledb_common::native::RouteTemplate>)>,
    usize,
    Vec<(u8, u8)>,
    HashMap<u16, Vec<u8>>,
    Option<StmtCursor>,
);
struct ConnState {
    io: PacketIo<MysqlStream>,
    ctx: Arc<ServerCtx>,
    up: UpstreamClient,
    id: AuthenticatedIdentity,
    auth_nonce: [u8; 20],
    peer_ip: String,
    caps: u32,
    multi: bool,
    vars: SessionVars,
    lsn: Lsn,
    global_ts: u64,
    sid: Option<Uuid>,
    sid_ep: Option<Arc<EndpointUrls>>,
    // None means an upstream expression may have changed the session value.
    sid_lid_synced: Option<u64>,
    has_table_locks: bool,
    last_warnings: Vec<SqlWarning>,
    tx: Option<(String, bool, Iso, Option<Arc<EndpointUrls>>)>,
    /// Deferred 0-RTT Native `BEGIN` (`(isolation, read_only, explicit)`), piggybacked onto
    /// the first `/v1/query`. `explicit == true` for explicit `BEGIN` / `START TRANSACTION` /
    /// `AND CHAIN`; `false` for implicit `autocommit = 0` transaction start.
    pending_tx: Option<(Iso, bool, bool)>,
    next_stmt: u32,
    stmts: HashMap<u32, PreparedStmt>,
    prep_sql_bytes: usize,
    long_data_bytes: usize,
    buffered_cursor_bytes: usize,
}

/// Safety-net Drop guard: guarantees metrics never drift and open tx/sessions are torn down even on panic/abort.
impl Drop for ConnState {
    fn drop(&mut self) {
        if let Ok(mut g) = self.ctx.conns.lock() {
            g.remove(&self.vars.conn_id);
        }
        let tx = self.tx.take();
        let (sid, sid_ep) = self.clear_sid();
        if tx.is_some() {
            self.ctx.metrics.dec_active_tx();
        }
        let n = self.stmts.len() as u64;
        if n > 0 {
            self.stmts.clear();
            self.ctx.metrics.sub(7, n);
        }
        if (tx.is_some() || sid.is_some())
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            let up = self.up.clone();
            rt.spawn(async move {
                if let Some((tx_id, _, _, tx_ep)) = tx {
                    let _ = rollback_tx_with_timeout(
                        &up,
                        &tx_id,
                        tx_ep.as_ref(),
                        Some(CLEANUP_TIMEOUT),
                    )
                    .await;
                }
                if let Some(s) = sid {
                    let p = format!("/v1/sessions/{s}");
                    let _ = up
                        .rpc_timeout_on(
                            sid_ep.as_ref(),
                            Method::DELETE,
                            &p,
                            &[],
                            None,
                            Some(CLEANUP_TIMEOUT),
                        )
                        .await;
                }
            });
        }
    }
}

#[derive(Serialize)]
struct TxBeginBody {
    isolation: Iso,
    read_only: bool,
}
#[derive(Serialize)]
struct TxCommitBody<'a> {
    tx_id: &'a str,
    durability: Dur,
}
#[derive(Serialize)]
struct TxRollbackBody<'a> {
    tx_id: &'a str,
}

async fn rollback_tx_with_timeout(
    up: &UpstreamClient,
    id: &str,
    ep: Option<&Arc<EndpointUrls>>,
    timeout: Option<Duration>,
) -> Res<()> {
    let body = TxRollbackBody { tx_id: id };
    match up
        .post_typed_on::<_, serde_json::Value>(
            ep,
            "/v1/tx/rollback",
            &[("x-tx-id", id)],
            Some(&body),
            timeout,
        )
        .await
    {
        Ok(_) | Err(E::Mysql { code: 1305, .. }) => Ok(()),
        Err(e) => Err(e),
    }
}

type Sd = watch::Receiver<bool>;
type Ctx = Arc<ServerCtx>;
pub(crate) async fn handle_connection(t: TcpStream, p: SocketAddr, cid: u32, ctx: Ctx, mut sd: Sd) {
    ctx.metrics.add(0, 1);
    ctx.metrics.add(1, 1);
    let _active_guard = ConnActiveGuard(ctx.clone());
    let mut up = ctx.upstream.clone();
    let hs = perform_handshake(MysqlStream::Plain(t), cid, &ctx, &mut up);
    let hs_res = tokio::select! {
        r = tokio::time::timeout(Duration::from_secs(15), hs) => r,
        _ = sd.changed() => return,
    };
    let (io, id, caps, db, auth_nonce) = match hs_res {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            ctx.metrics.add(2, 1);
            ctx.metrics.record_error(&e);
            tracing::warn!(cid, peer = %p, error = %e, "MySQL handshake/auth failed");
            return;
        }
        Err(_) => {
            ctx.metrics.add(2, 1);
            tracing::warn!(cid, peer = %p, "MySQL handshake timed out");
            return;
        }
    };
    tracing::debug!(cid, peer = %p, user = %id.0, tenant = %id.4, database = %db, "MySQL client connected");
    let (kill_tx, mut kill_rx) = watch::channel(false);
    if let Ok(mut g) = ctx.conns.lock() {
        g.insert(cid, (id.4.clone(), id.5.clone(), id.3, kill_tx));
    }
    let c = &ctx.cfg;
    let peer_ip = p.ip().to_string();
    let vars = SessionVars {
        conn_id: cid,
        user: id.0.clone(),
        user_host: format!("{}@{}", id.0, peer_ip),
        ver: c.server_version.clone(),
        max_pkt: c.max_allowed_packet,
        max_connections: c.max_connections,
        port: ctx.listen_port,
        hostname: resolve_proxy_hostname(c.listen),
        database: db,
        idle: c.idle_timeout_secs,
        default_idle: c.idle_timeout_secs,
        net_read_timeout_secs: c.net_read_timeout_secs,
        default_net_read_timeout_secs: c.net_read_timeout_secs,
        net_write_timeout_secs: c.net_write_timeout_secs,
        default_net_write_timeout_secs: c.net_write_timeout_secs,
        local_infile: c.local_infile,
        autocommit: true,
        ro_user: id.3,
        ..Default::default()
    };
    let max = c.max_allowed_packet;
    let mut st = ConnState {
        io,
        ctx: ctx.clone(),
        up,
        id,
        auth_nonce,
        peer_ip,
        caps,
        multi: caps & CLIENT_MULTI_STATEMENTS != 0,
        vars,
        lsn: 0,
        global_ts: 0,
        sid: None,
        sid_ep: None,
        sid_lid_synced: Some(0),
        has_table_locks: false,
        last_warnings: Vec::new(),
        tx: None,
        pending_tx: None,
        next_stmt: 1,
        stmts: HashMap::new(),
        prep_sql_bytes: 0,
        long_data_bytes: 0,
        buffered_cursor_bytes: 0,
    };
    if c.eager_sql_session
        && let Err(e) = st.ensure_session().await
    {
        tracing::warn!(cid, error = %e, "eager_sql_session failed");
    }
    // Reuse a single pinned Sleep timer across commands, dynamically honoring `SET wait_timeout`,
    // plus a dedicated `cursor_idle_timeout` wakeup so idle cursors never pin upstream resources for 8h (F-08).
    let mut conn_last_activity = tokio::time::Instant::now();
    let idle_sleep = tokio::time::sleep(Duration::from_secs(st.vars.idle.max(1)));
    tokio::pin!(idle_sleep);
    loop {
        if *kill_rx.borrow() {
            break;
        }
        st.reap_idle_cursors();
        st.io.w.seq = 0;
        let conn_deadline = conn_last_activity + Duration::from_secs(st.vars.idle.max(1));
        if tokio::time::Instant::now() >= conn_deadline {
            break;
        }
        let next_cursor_exp = st.next_cursor_expiry();
        let wake_at = next_cursor_exp.map_or(conn_deadline, |ce| ce.min(conn_deadline));
        let cursor_wake = next_cursor_exp.is_some_and(|ce| ce < conn_deadline);
        idle_sleep.as_mut().reset(wake_at);
        let pkt = tokio::select! {
            r = st.io.read_packet(max) => match r {
                Ok(p) => {
                    conn_last_activity = tokio::time::Instant::now();
                    p
                }
                Err(E::ConnectionClosed) => break,
                Err(e) => {
                    if st.io.send_err(&e).await.is_err() || e.is_fatal() {
                        break;
                    }
                    continue;
                }
            },
            _ = &mut idle_sleep => {
                if cursor_wake {
                    st.reap_idle_cursors();
                    continue;
                }
                break;
            }
            k = kill_rx.changed() => { if k.is_err() || *kill_rx.borrow() { break; } continue; }
            ch = sd.changed() => { if ch.is_err() || *sd.borrow() { break; } continue; }
        };
        let res = match pkt.split_first() {
            Some((&cmd, body)) => tokio::select! {
                r = st.dispatch(cmd, body) => r,
                k = kill_rx.changed() => {
                    if k.is_ok() && *kill_rx.borrow() {
                        Err(E::fatal(1317, "70100", "Query execution was interrupted"))
                    } else {
                        Ok(false)
                    }
                }
            },
            None => Err(E::mysql(1047, "08S01", "empty command")),
        };
        match res {
            Ok(true) => {}
            Ok(false) | Err(E::ConnectionClosed | E::Io(_)) => break,
            Err(e) => {
                let (code, _, msg) = e.to_mysql_err();
                st.last_warnings = vec![SqlWarning::error(code, msg)];
                st.vars.warning_count = 1;
                st.vars.error_count = 1;
                st.ctx.metrics.record_error(&e);
                if e.is_fatal() {
                    tracing::warn!(cid, user = %st.id.0, tenant = %st.id.4, error = %e, "fatal MySQL session error");
                }
                if st.io.send_err(&e).await.is_err() || e.is_fatal() {
                    break;
                }
            }
        }
    }
    tracing::debug!(cid, user = %st.id.0, tenant = %st.id.4, "MySQL client disconnected");
    st.cleanup_best_effort().await;
}

impl ConnState {
    fn qreq<'a>(&'a self, sql: &'a str, params: &'a [D], ro: bool, dur: Dur) -> QueryReq<'a> {
        QueryReq {
            database: &self.vars.database,
            session_id: self.sid,
            tx_id: self.tx.as_ref().map(|t| t.0.as_str()),
            begin_tx: if self.tx.is_none() {
                self.pending_tx.map(|(iso, ro, _)| (iso, ro))
            } else {
                None
            },
            tx_ep: self
                .tx
                .as_ref()
                .and_then(|t| t.3.as_ref())
                .or(self.sid_ep.as_ref()),
            min_lsn: self.lsn,
            min_global_ts: self.global_ts,
            durability: dur,
            read_pref: self.id.2.unwrap_or(self.ctx.cfg.read_preference),
            timeout_ms: self.vars.max_exec_ms(),
            fk_checks: (!self.vars.fk_checks).then_some(false),
            time_zone: (self.vars.tz_spec != TimeZoneSpec::Utc)
                .then(|| self.vars.effective_time_zone_str()),
            lock_wait_timeout_ms: (self.vars.lock_wait_timeout_secs != 50)
                .then(|| self.vars.lock_wait_timeout_secs.saturating_mul(1000)),
            group_concat_max_len: (self.vars.group_concat_max_len != 1024)
                .then_some(self.vars.group_concat_max_len),
            conn_id: Some(self.vars.conn_id),
            client_host: Some(self.peer_ip.as_str()),
            sql,
            params,
            is_read_only: ro,
            route_template: None,
        }
    }
    fn observe(&mut self, m: &RespMeta, body_lsn: u64) {
        if self.up.is_native() {
            return;
        }
        if m.global_ts > 0 {
            self.global_ts = self.global_ts.max(m.global_ts);
        } else if !m.is_cat {
            self.lsn = self.lsn.max(m.local_lsn).max(body_lsn);
        }
    }
    fn flags(&self, more: bool) -> u16 {
        (u16::from(self.tx.is_some() || self.pending_tx.is_some()) * SERVER_STATUS_IN_TRANS)
            | (u16::from(self.vars.autocommit) * SERVER_STATUS_AUTOCOMMIT)
            | (u16::from(more) * SERVER_MORE_RESULTS_EXISTS)
            | (u16::from(self.vars.has_no_backslash_escapes()) * SERVER_STATUS_NO_BACKSLASH_ESCAPES)
    }
    fn opts(&self, bin: bool, more: bool) -> WireOpts {
        WireOpts(self.caps, self.flags(false), bin, more)
    }
    fn push_ok(&mut self, more: bool, db: Option<&str>) {
        let f = self.flags(more);
        let w = self.last_warnings.len().min(u16::MAX as usize) as u16;
        self.io.w.ok_ex(self.caps, 0, 0, f, w, db);
    }
    fn clear_diagnostics(&mut self) {
        self.last_warnings.clear();
        self.vars.warning_count = 0;
        self.vars.error_count = 0;
    }
    async fn rs(&mut self, cols: &[ColumnMeta], rows: &[Vec<D>], bin: bool, more: bool) -> Res<()> {
        self.vars.last_affected = -1;
        let o = self.opts(bin, more);
        self.io.write_datum_rs("", o, cols, rows).await
    }
    async fn handle_query_err_tx_state(&mut self, pending_used: bool, pending_explicit: bool, e: &E) {
        let gone = e.is_kind("transaction_not_found")
            || e.is_kind("transaction_aborted")
            || matches!(
                e,
                E::Mysql {
                    code: 1305,
                    sql_state,
                    ..
                } if sql_state == "25000"
            );
        let deadlock = e.is_kind("deadlock") || matches!(e, E::Mysql { code: 1213, .. });
        // For implicit `autocommit = 0` lazy BEGINs (MEDIUM-4), clear `pending_tx` on any
        // statement error so `SERVER_STATUS_IN_TRANS` is never leaked. For explicit `BEGIN` /
        // `START TRANSACTION [READ ONLY]`, preserve `pending_tx` across normal statement errors
        // (e.g. 1062/1146/1290) so subsequent statements remain inside the transaction instead
        // of silently falling back to AUTOCOMMIT read-write.
        if pending_used && (!pending_explicit || e.is_fatal() || gone || deadlock) {
            self.pending_tx = None;
        }
        // On mid-transaction deadlock (`1213`), InnoDB rolls back the entire victim transaction:
        // clear BOTH `pending_tx` and `self.tx` (clearing `SERVER_STATUS_IN_TRANS`) and ensure
        // the upstream transaction is rolled back idempotently.
        if (gone || deadlock)
            && let Some((tx_id, _, _, ep)) = self.drop_tx()
            && deadlock
        {
            let _ = self
                .rollback_id(&tx_id, ep.as_ref(), Some(CLEANUP_TIMEOUT))
                .await;
        }
    }

    fn current_session_config_req(&self, include_sql_mode: bool) -> SessionConfigReq {
        SessionConfigReq {
            sql_mode: include_sql_mode.then(|| self.vars.effective_sql_mode().to_owned()),
            foreign_key_checks: Some(self.vars.fk_checks),
            time_zone: Some(self.vars.effective_time_zone_str().to_owned()),
            innodb_lock_wait_timeout: Some(self.vars.lock_wait_timeout_secs),
            group_concat_max_len: Some(self.vars.group_concat_max_len),
            conn_id: Some(self.vars.conn_id),
            client_host: Some(self.peer_ip.clone()),
            character_set_client: Some(self.vars.effective_charset_client().to_owned()),
            character_set_connection: Some(self.vars.effective_charset_connection().to_owned()),
            character_set_results: Some(
                self.vars
                    .effective_charset_results()
                    .unwrap_or("")
                    .to_owned(),
            ),
            collation_connection: Some(self.vars.effective_collation_connection().to_owned()),
        }
    }

    fn has_custom_charset_or_collation(&self) -> bool {
        self.vars.effective_charset_client() != "utf8mb4"
            || self.vars.effective_charset_connection() != "utf8mb4"
            || self.vars.effective_charset_results() != Some("utf8mb4")
            || self.vars.effective_collation_connection() != "utf8mb4_general_ci"
    }

    async fn heal_session_if_needed(&mut self, dur: Dur) -> Res<()> {
        let custom_mode = !self
            .vars
            .effective_sql_mode()
            .eq_ignore_ascii_case(crate::interceptor::DEFAULT_SQL_MODE);
        let custom_extra_cfg = !self.vars.fk_checks
            || self.vars.tz_spec != TimeZoneSpec::Utc
            || self.vars.lock_wait_timeout_secs != 50
            || self.vars.group_concat_max_len != 1024
            || self.has_custom_charset_or_collation();
        if self.ctx.cfg.eager_sql_session || custom_mode || custom_extra_cfg {
            let sid = self.ensure_session().await?;
            if custom_mode || custom_extra_cfg {
                let cfg = self.current_session_config_req(custom_mode);
                let applied = self
                    .up
                    .configure_session(sid, self.sid_ep.as_ref(), &cfg)
                    .await
                    .unwrap_or(false);
                if !applied && custom_mode {
                    let mode = self.vars.effective_sql_mode().to_string();
                    let params = [D::String(mode)];
                    let mut sreq = self.qreq("SET sql_mode = ?", &params, false, dur);
                    (sreq.tx_id, sreq.begin_tx, sreq.read_pref) =
                        (None, None, ReadPreference::Primary);
                    let _ = self.up.query(&sreq).await;
                }
            }
        }
        Ok(())
    }

    async fn run_sess_cmd(&mut self, sql: &str, dur: Dur) -> Res<UpRes> {
        self.run_sess_cmd_params(sql, &[], dur).await
    }

    async fn run_sess_cmd_params(&mut self, sql: &str, params: &[D], dur: Dur) -> Res<UpRes> {
        for attempt in 0..2 {
            let mut req = self.qreq(sql, params, false, dur);
            (req.tx_id, req.begin_tx, req.read_pref) = (None, None, ReadPreference::Primary);
            let target_ep = self
                .sid_ep
                .clone()
                .unwrap_or_else(|| self.up.primary_ep().clone());
            match self.up.query_ep_direct(&req, &target_ep).await {
                Ok(r) => return Ok(r),
                Err((e, is_connect)) if attempt == 0 && self.sid.is_some() => {
                    let sess_expired = e.is_kind("session_expired");
                    let sid_ep_dead = self.tx.is_none()
                        && !e.is_fatal()
                        && (is_connect || crate::upstream::is_node_draining(&e))
                        && (self.sid_ep.is_some() || self.up.is_native());
                    if sess_expired || sid_ep_dead {
                        if sid_ep_dead {
                            self.up.cooldown_endpoint(&target_ep.base);
                        }
                        let _ = self.clear_sid();
                        let sid = self.ensure_session().await?;
                        let restore_mode = !self
                            .vars
                            .effective_sql_mode()
                            .eq_ignore_ascii_case(crate::interceptor::DEFAULT_SQL_MODE)
                            && !sql.to_ascii_uppercase().starts_with("SET SQL_MODE");
                        let cfg = self.current_session_config_req(restore_mode);
                        let _ = self.up.configure_session(sid, self.sid_ep.as_ref(), &cfg).await;
                        continue;
                    }
                    return Err(e);
                }
                Err((e, _)) => return Err(e),
            }
        }
        Err(E::tx("session command retry exhausted"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_q_impl(
        &mut self,
        sql: &str,
        params: &[D],
        ro: bool,
        dur: Dur,
        allow_sess_heal: bool,
        allow_begin_tx: bool,
        route_template: Option<&simpledb_common::native::RouteTemplate>,
    ) -> Res<UpRes> {
        let mut req = self.qreq(sql, params, ro, dur);
        req.route_template = route_template;
        if !allow_begin_tx {
            req.begin_tx = None;
        }
        let pending_used = req.begin_tx;
        let pending_explicit = self.pending_tx.is_some_and(|(_, _, exp)| exp);
        let (query_res, failed_ep_base) =
            if pending_used.is_some() && self.sid.is_none() && req.tx_ep.is_none() {
                let cand = self.up.resolve_route_leader(
                    &self.vars.database,
                    sql,
                    params,
                    route_template,
                );
                (
                    self.up
                        .query_with_begin_affinity(&req, cand)
                        .await
                        .map_err(|e| (e, false)),
                    None,
                )
            } else if self.sid.is_some() && self.tx.is_none() {
                let ep = self
                    .sid_ep
                    .clone()
                    .unwrap_or_else(|| self.up.primary_ep().clone());
                let base = ep.base.clone();
                (
                    self.up
                        .query_ep_direct(&req, &ep)
                        .await
                        .map(|r| (r, self.sid_ep.clone())),
                    Some(base),
                )
            } else {
                (
                    self.up
                        .query(&req)
                        .await
                        .map(|r| (r, self.sid_ep.clone()))
                        .map_err(|e| (e, false)),
                    None,
                )
            };
        match query_res {
            Ok((r, pinned_ep)) => {
                if let Some((iso, tx_ro)) = pending_used {
                    let Some(tid) = r.meta.tx_id.clone() else {
                        return Err(E::proto("missing x-tx-id on piggybacked begin_tx response"));
                    };
                    self.pending_tx = None;
                    self.tx = Some((tid, tx_ro, iso, pinned_ep));
                    self.ctx.metrics.active_transactions.fetch_add(1, Relaxed);
                }
                self.observe(&r.meta, r.lsn);
                Ok(r)
            }
            Err((e, is_connect)) => {
                let sess_expired =
                    self.sid.is_some() && self.tx.is_none() && e.is_kind("session_expired");
                let sid_ep_dead = self.sid.is_some()
                    && self.tx.is_none()
                    && !e.is_fatal()
                    && (is_connect || crate::upstream::is_node_draining(&e))
                    && (self.sid_ep.is_some() || self.up.is_native());
                if sess_expired || sid_ep_dead {
                    if sid_ep_dead
                        && let Some(ref base) = failed_ep_base
                    {
                        self.up.cooldown_endpoint(base);
                    }
                    let _ = self.clear_sid();
                    if allow_sess_heal {
                        // Self-heal expired sessions or dead pinned session endpoints BEFORE
                        // modifying `pending_tx`, so retry preserves `begin_tx` and never
                        // auto-commits statement #1 of a transaction.
                        self.heal_session_if_needed(dur).await?;
                        let mut retry = self.qreq(sql, params, ro, dur);
                        retry.route_template = route_template;
                        if !allow_begin_tx {
                            retry.begin_tx = None;
                        }
                        let retry_pb = retry.begin_tx;
                        let retry_res =
                            if retry_pb.is_some() && self.sid.is_none() && retry.tx_ep.is_none() {
                                let cand = self.up.resolve_route_leader(
                                    &self.vars.database,
                                    sql,
                                    params,
                                    route_template,
                                );
                                self.up.query_with_begin_affinity(&retry, cand).await
                            } else {
                                self.up
                                    .query(&retry)
                                    .await
                                    .map(|r| (r, self.sid_ep.clone()))
                            };
                        return match retry_res {
                            Ok((r, pinned_ep)) => {
                                if let Some((iso, tx_ro)) = retry_pb {
                                    let Some(tid) = r.meta.tx_id.clone() else {
                                        return Err(E::proto(
                                            "missing x-tx-id on piggybacked begin_tx response",
                                        ));
                                    };
                                    self.pending_tx = None;
                                    self.tx = Some((tid, tx_ro, iso, pinned_ep));
                                    self.ctx.metrics.active_transactions.fetch_add(1, Relaxed);
                                }
                                self.observe(&r.meta, r.lsn);
                                Ok(r)
                            }
                            Err(e2) => {
                                self.handle_query_err_tx_state(
                                    pending_used.is_some(),
                                    pending_explicit,
                                    &e2,
                                )
                                .await;
                                Err(e2)
                            }
                        };
                    }
                }
                self.handle_query_err_tx_state(pending_used.is_some(), pending_explicit, &e)
                    .await;
                Err(e)
            }
        }
    }
    async fn run_q(&mut self, sql: &str, params: &[D], ro: bool, dur: Dur) -> Res<UpRes> {
        self.run_q_impl(sql, params, ro, dur, true, true, None).await
    }
    async fn run_q_meta(&mut self, sql: &str, params: &[D], ro: bool, dur: Dur) -> Res<UpRes> {
        self.run_q_impl(sql, params, ro, dur, true, false, None).await
    }
    fn drop_tx(&mut self) -> Option<(String, bool, Iso, Option<Arc<EndpointUrls>>)> {
        self.pending_tx = None;
        self.tx.take().inspect(|_| {
            self.ctx.metrics.dec_active_tx();
        })
    }
    async fn rollback_id(
        &self,
        id: &str,
        ep: Option<&Arc<EndpointUrls>>,
        timeout: Option<Duration>,
    ) -> Res<()> {
        rollback_tx_with_timeout(&self.up, id, ep, timeout).await
    }
    fn clear_stmts(&mut self) {
        let n = self.stmts.len() as u64;
        if n > 0 {
            self.stmts.clear();
            self.ctx.metrics.sub(7, n);
        }
        self.prep_sql_bytes = 0;
        self.long_data_bytes = 0;
        self.buffered_cursor_bytes = 0;
    }
    fn reap_idle_cursors(&mut self) -> usize {
        let ttl = Duration::from_secs(self.ctx.cfg.cursor_idle_timeout_secs.max(1));
        let now = Instant::now();
        let mut closed = 0usize;
        for st in self.stmts.values_mut() {
            if let Some(ref cur) = st.4
                && now.duration_since(cur.last_active) >= ttl
                && let Some(c) = st.4.take()
            {
                self.buffered_cursor_bytes =
                    self.buffered_cursor_bytes.saturating_sub(c.buffered_bytes);
                closed += 1;
            }
        }
        closed
    }
    fn next_cursor_expiry(&self) -> Option<tokio::time::Instant> {
        let ttl = Duration::from_secs(self.ctx.cfg.cursor_idle_timeout_secs.max(1));
        let mut earliest: Option<Instant> = None;
        for st in self.stmts.values() {
            if let Some(ref cur) = st.4 {
                let exp = cur.last_active + ttl;
                earliest = Some(earliest.map_or(exp, |e| e.min(exp)));
            }
        }
        earliest.map(|e| {
            let rem = e.saturating_duration_since(Instant::now());
            tokio::time::Instant::now() + rem
        })
    }
    fn clear_sid(&mut self) -> (Option<Uuid>, Option<Arc<EndpointUrls>>) {
        let s = self.sid.take();
        let ep = self.sid_ep.take();
        self.has_table_locks = false;
        if s.is_some() {
            self.sid_lid_synced = Some(0);
            self.ctx.metrics.dec_active_session();
        }
        (s, ep)
    }
    async fn cleanup_best_effort(&mut self) {
        if let Some((id, _, _, ep)) = self.drop_tx() {
            let _ = self.rollback_id(&id, ep.as_ref(), Some(CLEANUP_TIMEOUT)).await;
        }
        let (s_opt, sid_ep) = self.clear_sid();
        if let Some(s) = s_opt {
            let p = format!("/v1/sessions/{s}");
            let _ = self
                .up
                .rpc_timeout_on(
                    sid_ep.as_ref(),
                    Method::DELETE,
                    &p,
                    &[],
                    None,
                    Some(CLEANUP_TIMEOUT),
                )
                .await;
        }
        self.clear_stmts();
    }
    async fn cleanup_strict(&mut self) -> Res<()> {
        self.pending_tx = None;
        if let Some((ref id, _, _, ref ep)) = self.tx {
            let (id, ep) = (id.clone(), ep.clone());
            self.rollback_id(&id, ep.as_ref(), None).await?;
            let _ = self.drop_tx();
        }
        if let Some(s) = self.sid {
            let p = format!("/v1/sessions/{s}");
            match self
                .up
                .rpc_timeout_on(self.sid_ep.as_ref(), Method::DELETE, &p, &[], None, None)
                .await
            {
                Ok(_) | Err(E::Mysql { code: 1049, .. }) => {
                    let _ = self.clear_sid();
                }
                Err(ref e) if e.is_kind("session_expired") => {
                    let _ = self.clear_sid();
                }
                Err(e) => return Err(e),
            }
        }
        self.clear_stmts();
        Ok(())
    }
    async fn ensure_session(&mut self) -> Res<Uuid> {
        if let Some(s) = self.sid {
            return Ok(s);
        }
        let (v, chosen_ep) = if let Some(ref tx) = self.tx {
            let target_ep = tx.3.clone();
            let (v, _) = self
                .up
                .post_typed_on::<(), SessionResp>(
                    target_ep.as_ref(),
                    "/v1/sessions",
                    &[
                        ("x-db-durability", "sync"),
                        ("x-db-client-host", self.peer_ip.as_str()),
                    ],
                    None,
                    None,
                )
                .await?;
            (v, target_ep)
        } else if self.up.is_native() {
            let (v, _, used_ep) = self
                .up
                .post_typed_native_failover::<(), SessionResp>(
                    "/v1/sessions",
                    &[
                        ("x-db-durability", "sync"),
                        ("x-db-client-host", self.peer_ip.as_str()),
                    ],
                    None,
                    None,
                    None,
                )
                .await?;
            (v, used_ep)
        } else {
            let (v, _) = self
                .up
                .post_typed_on::<(), SessionResp>(
                    None,
                    "/v1/sessions",
                    &[
                        ("x-db-durability", "sync"),
                        ("x-db-client-host", self.peer_ip.as_str()),
                    ],
                    None,
                    None,
                )
                .await?;
            (v, None)
        };
        let s = v.session_id.parse().map_err(|_| E::proto("sid"))?;
        self.sid = Some(s);
        self.sid_ep = chosen_ep;
        self.ctx.metrics.inc_active_session();
        Ok(s)
    }
    async fn begin_tx_lazy(
        &mut self,
        iso_ov: Option<Iso>,
        ro_ov: Option<bool>,
        consistent_snapshot: bool,
        explicit: bool,
    ) -> Res<()> {
        if self.tx.is_some() || self.pending_tx.is_some() {
            self.end_tx(true).await?;
        }
        let iso = iso_ov
            .or(self.vars.next_iso.take())
            .unwrap_or(self.vars.iso);
        // BUG-C10: `ro_user` (`self.id.3`) must never be overridden by `START TRANSACTION READ WRITE`.
        let ro = self.id.3
            || ro_ov
                .or(self.vars.next_ro.take())
                .unwrap_or(self.vars.tx_ro);
        // Zero-RTT lazy BEGIN on Native Multi-Raft (matching MySQL/TiDB default BEGIN
        // semantics; `WITH CONSISTENT SNAPSHOT` pins eagerly via `/v1/tx/begin`).
        if self.up.is_native() && !consistent_snapshot {
            self.pending_tx = Some((iso, ro, explicit));
            return Ok(());
        }
        self.begin_tx(Some(iso), Some(ro)).await
    }
    async fn materialize_pending_tx(&mut self) -> Res<()> {
        if let Some((iso, ro, _)) = self.pending_tx.take() {
            self.begin_tx(Some(iso), Some(ro)).await?;
        }
        Ok(())
    }
    async fn begin_tx(&mut self, iso_ov: Option<Iso>, ro_ov: Option<bool>) -> Res<()> {
        if self.tx.is_some() || self.pending_tx.is_some() {
            self.end_tx(true).await?;
        }
        let iso = iso_ov
            .or(self.vars.next_iso.take())
            .unwrap_or(self.vars.iso);
        let ro = self.id.3
            || ro_ov
                .or(self.vars.next_ro.take())
                .unwrap_or(self.vars.tx_ro);
        let (ls, gs) = (self.lsn.to_string(), self.global_ts.to_string());
        let db_hdr = self.vars.database.clone();
        let mut ex = vec![("x-db-durability", dur_s(self.ctx.cfg.durability))];
        if !db_hdr.is_empty() && db_hdr.bytes().all(|b| (0x20..=0x7E).contains(&b)) {
            ex.push(("x-db-database", &db_hdr));
        }
        if !self.up.is_native() {
            if self.lsn > 0 {
                ex.push(("x-db-min-lsn", &ls));
            }
            if self.global_ts > 0 {
                ex.push(("x-db-min-global-ts", &gs));
            }
        }
        let b = TxBeginBody {
            isolation: iso,
            read_only: ro,
        };
        let (v, meta, chosen_ep) = if self.sid.is_some() {
            let target_ep = self
                .sid_ep
                .clone()
                .unwrap_or_else(|| self.up.primary_ep().clone());
            match self
                .up
                .post_typed_ep_direct::<_, BeginTxResp>(&target_ep, "/v1/tx/begin", &ex, Some(&b), None)
                .await
            {
                Ok((v, meta)) => (v, meta, self.sid_ep.clone()),
                Err((e, is_connect))
                    if !e.is_fatal()
                        && (is_connect || crate::upstream::is_node_draining(&e))
                        && (self.sid_ep.is_some() || self.up.is_native()) =>
                {
                    let dead_base = target_ep.base.clone();
                    self.up.cooldown_endpoint(&dead_base);
                    let _ = self.clear_sid();
                    self.up
                        .post_typed_native_failover::<_, BeginTxResp>(
                            "/v1/tx/begin",
                            &ex,
                            Some(&b),
                            None,
                            Some(&dead_base),
                        )
                        .await?
                }
                Err((e, _)) => return Err(e),
            }
        } else if self.up.is_native() {
            self.up
                .post_typed_native_failover::<_, BeginTxResp>(
                    "/v1/tx/begin",
                    &ex,
                    Some(&b),
                    None,
                    None,
                )
                .await?
        } else {
            let (v, meta) = self
                .up
                .post_typed_on::<_, BeginTxResp>(None, "/v1/tx/begin", &ex, Some(&b), None)
                .await?;
            (v, meta, None)
        };
        self.observe(&meta, v.read_lsn);
        self.tx = Some((v.tx_id, ro, iso, chosen_ep));
        self.ctx.metrics.active_transactions.fetch_add(1, Relaxed);
        Ok(())
    }
    async fn end_tx(&mut self, commit: bool) -> Res<()> {
        if self.tx.is_none() && self.pending_tx.take().is_some() {
            return Ok(());
        }
        if !commit {
            let Some((ref id, _, _, ref ep)) = self.tx else {
                return Ok(());
            };
            let (id, ep) = (id.clone(), ep.clone());
            // Do NOT clear `self.tx` before confirming rollback succeeded (or 1305 TransactionNotFound),
            // so transient network failures never orphan upstream locks silently.
            self.rollback_id(&id, ep.as_ref(), None).await?;
            let _ = self.drop_tx();
            return Ok(());
        }
        let Some((id, _, _, ep)) = self.drop_tx() else {
            return Ok(());
        };
        let (dur, ik) = (self.ctx.cfg.durability, Uuid::new_v4().to_string());
        let mut ex = vec![
            ("x-tx-id", &*id),
            ("x-db-durability", dur_s(dur)),
        ];
        // On Native Multi-Raft, an explicit random Idempotency-Key hashes to an arbitrary
        // receipt bucket across all data groups, forcing ~92% of intra-shard 1PC commits
        // into cross-shard 2PC. Native commits already carry an automatic co-located
        // transaction receipt keyed by `x-tx-id`, so only attach synthetic idempotency
        // keys for legacy single-node upstreams.
        if !self.up.is_native() {
            ex.push(("idempotency-key", &ik));
        } else {
            ex.push(("x-db-no-receipt", "1"));
        }
        let b = TxCommitBody {
            tx_id: &id,
            durability: dur,
        };
        match self
            .up
            .post_typed_on::<_, CommitTxResp>(ep.as_ref(), "/v1/tx/commit", &ex, Some(&b), None)
            .await
        {
            Ok((v, meta)) => {
                self.observe(&meta, v.commit_lsn);
                Ok(())
            }
            Err(e) => {
                if !e.is_fatal()
                    && !matches!(
                        e,
                        E::Mysql {
                            code: 1305 | 1180 | 2013,
                            ..
                        }
                    )
                {
                    let _ = self
                        .rollback_id(&id, ep.as_ref(), Some(CLEANUP_TIMEOUT))
                        .await;
                }
                Err(e)
            }
        }
    }

    async fn dispatch(&mut self, cmd: u8, body: &[u8]) -> Res<bool> {
        // F-08: Reap expired idle cursors on every command start (so COM_PING cannot pin them forever).
        self.reap_idle_cursors();
        let (caps, fl) = (self.caps, self.flags(false));
        match cmd {
            COM_QUIT => return Ok(false),
            COM_PING => {
                self.up.ping_conn().await?;
                self.io.send_ok(caps, fl, None).await?;
            }
            COM_STATISTICS => {
                let s = self.ctx.metrics.render_mysql_statistics();
                self.io.w.frame(s.as_bytes());
                self.io.flush().await?;
            }
            COM_PROCESS_KILL => {
                let target_id = u32_le(body)?;
                self.handle_process_kill(target_id, false).await?;
                self.io.flush().await?;
            }
            COM_CHANGE_USER => self.handle_change_user(body).await?,
            COM_INIT_DB => {
                self.use_db(utf8(body)?.trim()).await?;
                let d = self.vars.database.clone();
                self.io.send_ok(caps, self.flags(false), Some(&d)).await?;
            }
            COM_QUERY => self.handle_query(utf8(body)?).await?,
            COM_FIELD_LIST => self.handle_field_list(body).await?,
            COM_STMT_PREPARE => self.handle_prepare(utf8(body)?).await?,
            COM_STMT_SEND_LONG_DATA => {
                const LONG_DATA_ENTRY_OVERHEAD: usize = 64;
                ensure!(body.len() >= 6, E::proto("truncated LONG_DATA"));
                let (sid, pid) = (u32_le(body)?, u16::from_le_bytes([body[4], body[5]]));
                let max = self.ctx.cfg.max_allowed_packet;
                let payload_len = body.len() - 6;
                if let Some(st) = self.stmts.get_mut(&sid)
                    && usize::from(pid) < st.1
                {
                    let is_new = !st.3.contains_key(&pid);
                    let charge = payload_len.saturating_add(if is_new { LONG_DATA_ENTRY_OVERHEAD } else { 0 });
                    let ok = self.long_data_bytes.saturating_add(charge) <= max;
                    ensure!(ok, E::too_large(max));
                    st.3.entry(pid).or_default().extend_from_slice(&body[6..]);
                    self.long_data_bytes = self.long_data_bytes.saturating_add(charge);
                }
            }
            COM_STMT_EXECUTE => self.handle_execute(body).await?,
            COM_STMT_FETCH => self.handle_stmt_fetch(body).await?,
            COM_STMT_RESET => {
                let id = u32_le(body)?;
                let e = || E::mysql(1243, "HY000", format!("Unknown stmt ({id})"));
                let st = self.stmts.get_mut(&id).ok_or_else(e)?;
                let freed: usize = st.3.values().map(|v| v.len().saturating_add(64)).sum();
                st.3.clear();
                let freed_cur = st.4.take().map_or(0, |c| c.buffered_bytes);
                self.long_data_bytes = self.long_data_bytes.saturating_sub(freed);
                self.buffered_cursor_bytes = self.buffered_cursor_bytes.saturating_sub(freed_cur);
                self.io.send_ok(caps, fl, None).await?;
            }
            COM_STMT_CLOSE => {
                if let Ok(id) = u32_le(body)
                    && let Some(st) = self.stmts.remove(&id)
                {
                    let freed_ld: usize = st.3.values().map(|v| v.len().saturating_add(64)).sum();
                    let freed_cur = st.4.as_ref().map_or(0, |c| c.buffered_bytes);
                    self.prep_sql_bytes = self.prep_sql_bytes.saturating_sub(st.0.0.len());
                    self.long_data_bytes = self.long_data_bytes.saturating_sub(freed_ld);
                    self.buffered_cursor_bytes =
                        self.buffered_cursor_bytes.saturating_sub(freed_cur);
                    self.ctx.metrics.sub(7, 1);
                }
            }
            COM_SET_OPTION => {
                ensure!(body.len() >= 2, E::proto("SET_OPTION"));
                match u16::from_le_bytes([body[0], body[1]]) {
                    0 => self.multi = true,
                    1 => self.multi = false,
                    o => return Err(E::mysql(1235, "42000", format!("unknown option {o}"))),
                }
                self.io.w.rowset_eof(caps, fl);
                self.io.flush().await?;
            }
            COM_RESET_CONNECTION => {
                // Propagate cleanup failures so connection pools never inherit leaked locks/sessions;
                // preserve current schema per MySQL 8.x spec and reset multi-statement option.
                self.cleanup_strict().await?;
                let cur_db = self.vars.database.clone();
                self.vars.reset(&cur_db);
                self.io.w.tz = TimeZoneSpec::Utc;
                self.io.set_timeouts(
                    Duration::from_secs(self.vars.net_read_timeout_secs.max(1)),
                    Duration::from_secs(self.vars.net_write_timeout_secs.max(1)),
                );
                self.has_table_locks = false;
                self.clear_diagnostics();
                self.multi = self.caps & CLIENT_MULTI_STATEMENTS != 0;
                if self.ctx.cfg.eager_sql_session {
                    self.ensure_session().await?;
                }
                self.io.send_ok(caps, self.flags(false), None).await?;
            }
            o => return Err(E::mysql(1047, "08S01", format!("Unknown cmd 0x{o:02x}"))),
        }
        Ok(true)
    }

    async fn use_db(&mut self, db: &str) -> Res<()> {
        let ok = !db.is_empty() && !db.bytes().any(|b| b < 0x20 || b == 0x7F);
        ensure!(ok, E::mysql(1049, "42000", "Unknown database ''"));
        let sql = format!("USE `{}`", db.replace('`', "``"));
        let r = self
            .run_q_meta(&sql, &[], false, self.ctx.cfg.durability)
            .await?;
        self.vars.database = r.new_database.unwrap_or_else(|| db.into());
        Ok(())
    }

    async fn handle_query(&mut self, raw_sql: &str) -> Res<()> {
        let (start, t) = (Instant::now(), raw_sql.trim());
        let extracted_tp = extract_sqlcommenter_traceparent(raw_sql);
        let tc = ProxyTraceCtx::from_optional_traceparent(
            extracted_tp.as_deref(),
            self.ctx.otel.sample_ratio(),
            self.ctx.otel.is_enabled(),
        );
        let child_tp = tc.child_traceparent();
        let res = PROXY_TRACEPARENT
            .scope(child_tp, async {
                ensure!(!t.is_empty(), E::mysql(1065, "42000", "Query was empty"));
                let no_bs = self.vars.has_no_backslash_escapes();
                let semi = t.as_bytes().iter().position(|&b| b == b';');
                if semi.is_none() || semi == Some(t.len() - 1) {
                    let s = t.strip_suffix(';').unwrap_or(t).trim();
                    if s.is_empty() {
                        self.push_ok(false, None);
                    } else {
                        self.exec_action(s, classify_statement_ext(s, no_bs)?, &[], false, false)
                            .await?;
                    }
                } else {
                    let stmts = split_sql_statements_ext(raw_sql, no_bs);
                    ensure!(stmts.len() <= 1 || self.multi, E::syntax("multi-stmt off"));
                    ensure!(
                        stmts.len() <= self.ctx.cfg.max_multi_statements,
                        E::syntax(format!(
                            "too many statements (max {})",
                            self.ctx.cfg.max_multi_statements
                        ))
                    );
                    if stmts.is_empty() {
                        self.push_ok(false, None);
                    } else {
                        self.exec_multi(&stmts).await?;
                    }
                }
                self.io.flush().await
            })
            .await;
        let us = start.elapsed().as_micros() as u64;
        let ms = us as f64 / 1000.0;
        self.ctx.metrics.record_query(false, res.is_ok(), us);
        let is_slow = ms >= self.ctx.cfg.slow_query_threshold_ms as f64;
        if is_slow {
            self.ctx.metrics.record_slow_query();
            let (_, norm) = simpledb_common::observability::normalize_sql_digest(t);
            let snippet: String = norm.chars().take(512).collect();
            tracing::warn!(
                target: "simpledb_mysql_proxy::slow_query",
                conn_id = self.vars.conn_id,
                user = %self.id.0,
                tenant = %self.id.4,
                database = %self.vars.database,
                trace_id = tc.trace_id_str(),
                duration_ms = ms,
                ok = res.is_ok(),
                sql = %snippet,
                "MySQL proxy slow query detected"
            );
        }
        let err_msg = res.as_ref().err().map(ToString::to_string);
        self.ctx.otel.record(&tc, "mysql.query", res.is_ok(), is_slow, || {
            let mut attrs = vec![
                ("db.system", "mysql".into()),
                ("db.tenant", self.id.4.clone()),
                ("db.name", self.vars.database.clone()),
                ("mysql.protocol", "text".into()),
                ("mysql.conn_id", self.vars.conn_id.to_string()),
            ];
            if let Some(m) = err_msg {
                attrs.push(("error.message", m));
            }
            attrs
        });
        res
    }

    async fn exec_multi(&mut self, stmts: &[&str]) -> Res<()> {
        let mut cur_no_bs = self.vars.has_no_backslash_escapes();
        let mut acts = Vec::with_capacity(stmts.len());
        for s in stmts {
            acts.push(classify_statement_ext(s, cur_no_bs)?);
        }
        let mut i = 0;
        while i < stmts.len() {
            if self.tx.is_none()
                && self.pending_tx.is_none()
                && acts[i] == A::TxBegin
                && let Some(end) = find_tx_batch_end(&acts, i)
            {
                let (iso_ov, ro_ov) = parse_tx_begin(stmts[i])?;
                let ro = self.id.3
                    || ro_ov.or(self.vars.next_ro).unwrap_or(self.vars.tx_ro);
                let iso = iso_ov.or(self.vars.next_iso).unwrap_or(self.vars.iso);
                if !ro {
                    (self.vars.next_iso, self.vars.next_ro) = (None, None);
                    self.run_tx_batch(&stmts[i + 1..end], iso, end + 1 < stmts.len())
                        .await?;
                    i = end + 1;
                    continue;
                }
            }
            let (lim, mut end) = ((i + MAX_BATCH).min(stmts.len()), i);
            while end < lim && is_batchable(acts[end]) {
                end += 1;
            }
            if end - i >= 2 {
                self.exec_batch(&stmts[i..end], &acts[i..end], end < stmts.len())
                    .await?;
                i = end;
            } else {
                let was_set = acts[i] == A::Set;
                self.exec_action(stmts[i], acts[i], &[], false, i + 1 < stmts.len())
                    .await?;
                i += 1;
                if was_set {
                    let new_no_bs = self.vars.has_no_backslash_escapes();
                    if new_no_bs != cur_no_bs {
                        cur_no_bs = new_no_bs;
                        for j in i..stmts.len() {
                            acts[j] = classify_statement_ext(stmts[j], cur_no_bs)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn run_tx_batch(&mut self, sqls: &[&str], iso: Iso, more: bool) -> Res<()> {
        let mut rewritten: Vec<String> = Vec::with_capacity(sqls.len());
        for &s in sqls {
            if let Some(rw) = self.vars.rewrite_proxy_vars_in_sql(s, None)? {
                rewritten.push(rw);
            } else {
                rewritten.push(s.to_owned());
            }
        }
        let eff_sqls: Vec<&str> = rewritten.iter().map(String::as_str).collect();
        let req = self.qreq("", &[], false, self.ctx.cfg.durability);
        let res = self.up.tx_batch(&req, iso, &eff_sqls).await?;
        let st =
            SERVER_STATUS_IN_TRANS | (u16::from(self.vars.autocommit) * SERVER_STATUS_AUTOCOMMIT);
        let o = WireOpts(self.caps, st, false, true);
        self.io.w.ok(o.0, 0, 0, o.eff(), None);
        self.apply_res(&res, o).await?;
        self.vars.last_affected = 0;
        self.push_ok(more, None);
        Ok(())
    }

    async fn exec_part(&mut self, part: &[&str], acts: &[A], ro: bool, d: Dur, m: bool) -> Res<()> {
        if part.len() == 1 {
            let o = self.opts(false, m);
            return self.exec_up(part[0], &[], ro, d, o).await;
        }
        let o = self.opts(false, m);
        match self.exec_up(&part.join("\n;\n"), &[], ro, d, o).await {
            Ok(()) => return Ok(()),
            Err(ref e) if e.is_kind("unsupported") && e.statement_index().is_none() => {}
            Err(e) => return Err(e),
        }
        for (idx, (&s, &a)) in part.iter().zip(acts).enumerate() {
            let s_ro = matches!(a, A::Upstream { f } if f & UP_RO != 0);
            let o = self.opts(false, m || idx + 1 < part.len());
            self.exec_up(s, &[], s_ro, d, o).await?;
        }
        Ok(())
    }

    async fn exec_batch(&mut self, sqls: &[&str], acts: &[A], more: bool) -> Res<()> {
        // F-11: Rewrite proxy-managed `@user_var` and `@@sysvar` references in batched statements
        // (mirroring `run_tx_batch`) so multi-statement batches never silently drop variable values.
        let mut rewritten: Vec<String> = Vec::with_capacity(sqls.len());
        for &s in sqls {
            if let Some(rw) = self.vars.rewrite_proxy_vars_in_sql(s, None)? {
                rewritten.push(rw);
            } else {
                rewritten.push(s.to_owned());
            }
        }
        let eff_sqls: Vec<&str> = rewritten.iter().map(String::as_str).collect();
        let dur = self.ctx.cfg.durability;
        let need = acts
            .iter()
            .any(|a| matches!(a, A::Upstream { f } if f & UP_TX != 0));
        if self.pending_tx.is_some() {
            self.materialize_pending_tx().await?;
        }
        if !self.vars.autocommit && self.tx.is_none() && need {
            self.begin_tx(None, None).await?;
        }
        let all_ro = acts
            .iter()
            .all(|a| matches!(a, A::Upstream { f } if f & UP_RO != 0));
        // For autocommit multi-write batches, execute sequentially so earlier committed statements
        // emit their OK(MORE_RESULTS_EXISTS) packets accurately if a later statement errors.
        if !all_ro && self.tx.is_none() {
            for (idx, (&s, &a)) in eff_sqls.iter().zip(acts).enumerate() {
                let s_ro = matches!(a, A::Upstream { f } if f & UP_RO != 0);
                let o = self.opts(false, more || idx + 1 < eff_sqls.len());
                self.exec_up(s, &[], s_ro, dur, o).await?;
            }
            return Ok(());
        }
        // Always preserve configured `dur` (never silently downgrade Sync writes to Async);
        // send contiguous read-only or in-tx batch in one `/v1/query` round-trip.
        self.exec_part(&eff_sqls, acts, all_ro, dur, more).await
    }

    async fn apply_res(&mut self, res: &UpRes, o: WireOpts) -> Res<()> {
        let implicit_commit = res.tx_committed_implicitly
            || res.results.iter().any(|s| s.tx_committed_implicitly);
        if implicit_commit {
            let _ = self.drop_tx();
        }
        let eff_warnings = if !res.warnings.is_empty() {
            res.warnings.clone()
        } else {
            res.results
                .last()
                .map(|s| s.warnings.clone())
                .unwrap_or_default()
        };
        self.last_warnings = eff_warnings;
        self.vars.warning_count = self.last_warnings.len() as u64;
        self.vars.error_count = 0;
        let eff_o = if implicit_commit {
            WireOpts(o.0, o.1 & !SERVER_STATUS_IN_TRANS, o.2, o.3)
        } else {
            o
        };
        let (lsn, lid, ndb, aff) = self
            .io
            .write_upstream_res(&self.vars.database, eff_o, res)
            .await?;
        self.observe(&res.meta, lsn);
        if let Some(d) = ndb {
            self.vars.database = d;
        }
        if let Some(l) = lid {
            self.vars.last_insert_id = l;
            if self.sid.is_some() {
                self.sid_lid_synced = Some(l);
            }
        }
        self.vars.last_affected = aff;
        Ok(())
    }

    async fn exec_up(&mut self, sql: &str, ps: &[D], ro: bool, d: Dur, o: WireOpts) -> Res<()> {
        let r = self.run_q(sql, ps, ro, d).await?;
        self.apply_res(&r, o).await
    }

    async fn seed_insert_id(&mut self) -> Res<()> {
        self.ensure_session().await?;
        if self
            .sid_lid_synced
            .is_some_and(|id| id != self.vars.last_insert_id)
        {
            let sql = format!("SELECT LAST_INSERT_ID({})", self.vars.last_insert_id);
            self.run_sess_cmd(&sql, self.ctx.cfg.durability).await?;
            self.sid_lid_synced = Some(self.vars.last_insert_id);
        }
        Ok(())
    }

    async fn exec_action(&mut self, sql: &str, act: A, ps: &[D], bin: bool, more: bool) -> Res<()> {
        self.exec_action_with_route(sql, act, ps, bin, more, None)
            .await
    }

    async fn exec_action_with_route(
        &mut self,
        sql: &str,
        act: A,
        ps: &[D],
        bin: bool,
        more: bool,
        route_template: Option<&simpledb_common::native::RouteTemplate>,
    ) -> Res<()> {
        let (dur, mut ok_db) = (self.ctx.cfg.durability, None::<Option<String>>);
        if self.sid_lid_synced.is_none()
            && matches!(act, A::LocalSelect | A::Set)
            && has_last_insert_id_hint(sql)
        {
            // Aliases, projections and arithmetic cannot tell us what the
            // setter stored. Read the session value only on local demand.
            let r = self.run_sess_cmd("SELECT LAST_INSERT_ID()", dur).await?;
            let id = match r.rows.first().and_then(|row| row.first()) {
                Some(D::UInt64(v)) => *v,
                Some(D::Int64(v)) if *v >= 0 => *v as u64,
                _ => return Err(E::proto("invalid LAST_INSERT_ID() response")),
            };
            self.vars.last_insert_id = id;
            self.sid_lid_synced = Some(id);
        }
        match act {
            A::Empty => {
                self.clear_diagnostics();
                self.push_ok(more, None);
            }
            A::TxBegin => {
                let (iso, ro, snap) = parse_tx_begin_ex(sql)?;
                self.begin_tx_lazy(iso, ro, snap, true).await?;
                self.clear_diagnostics();
                ok_db = Some(None);
            }
            A::TxEnd(commit, chain) => {
                let prev = self
                    .tx
                    .as_ref()
                    .map(|t| (t.1, t.2))
                    .or_else(|| self.pending_tx.map(|(iso, ro, _)| (ro, iso)));
                self.end_tx(commit).await?;
                if chain && let Some((ro, iso)) = prev {
                    self.begin_tx_lazy(Some(iso), Some(ro), false, true).await?;
                }
                self.clear_diagnostics();
                ok_db = Some(None);
            }
            A::UseDb => {
                self.use_db(&parse_use(sql)?).await?;
                self.clear_diagnostics();
                ok_db = Some(Some(self.vars.database.clone()));
            }
            A::LockTables => {
                if self.tx.is_some() || self.pending_tx.is_some() {
                    self.end_tx(true).await?;
                }
                self.ensure_session().await?;
                let o = self.opts(bin, more);
                let r = self.run_q_impl(sql, ps, false, dur, false, true, None).await?;
                self.has_table_locks = true;
                self.apply_res(&r, o).await?;
            }
            A::UnlockTables => {
                // Per MySQL 8.0/8.4 spec, `UNLOCK TABLES` only implicitly commits an active
                // transaction when the session actually holds table locks (`has_table_locks == true`).
                // When no table locks are held (e.g. `mysqldump --single-transaction` before
                // `SAVEPOINT sp`), it is a no-op that preserves `SERVER_STATUS_IN_TRANS`!
                if self.has_table_locks {
                    if self.tx.is_some() || self.pending_tx.is_some() {
                        self.end_tx(true).await?;
                    }
                    self.ensure_session().await?;
                    let o = self.opts(bin, more);
                    let r = self.run_q_impl(sql, ps, false, dur, false, true, None).await?;
                    self.has_table_locks = false;
                    self.apply_res(&r, o).await?;
                } else {
                    self.clear_diagnostics();
                    ok_db = Some(None);
                }
            }
            A::LoadDataLocal => {
                self.handle_load_data_local(sql, more).await?;
            }
            A::Kill(target_id, is_query) => {
                self.handle_process_kill(target_id, is_query).await?;
            }
            A::Set => {
                let mut staged = self.vars.stage_set(
                    sql,
                    ps,
                    self.ctx.cfg.max_user_vars,
                    self.ctx.cfg.max_user_vars_bytes,
                )?;
                // Evaluate complex `SET @var = <expr>` assignments upstream so expressions like
                // `SET @a = 1 + 2, @b = @a + 10` see prior staged vars and exact parameter slices!
                if !staged.pending_user_evals.is_empty() {
                    let pending = std::mem::take(&mut staged.pending_user_evals);
                    for (k, rhs_expr, p_start, p_len) in pending {
                        let base_q = format!("SELECT ({rhs_expr})");
                        let eval_sql = self
                            .vars
                            .rewrite_proxy_vars_in_sql(&base_q, Some(&staged))?
                            .unwrap_or(base_q);
                        let sub_ps = if p_start < ps.len() {
                            &ps[p_start..p_start.saturating_add(p_len).min(ps.len())]
                        } else {
                            &[]
                        };
                        let r = self.run_q(&eval_sql, sub_ps, true, dur).await?;
                        let val = r
                            .rows
                            .first()
                            .and_then(|row| row.first())
                            .cloned()
                            .unwrap_or(D::Null);
                        self.vars.stage_resolved_user_var(
                            &mut staged,
                            k,
                            val,
                            self.ctx.cfg.max_user_vars,
                            self.ctx.cfg.max_user_vars_bytes,
                        )?;
                    }
                }
                let mode_changed = staged.sql_mode.as_ref().is_some_and(|m| {
                    !m.trim()
                        .eq_ignore_ascii_case(self.vars.effective_sql_mode())
                });
                if let Some(ref mode) = staged.sql_mode
                    && mode_changed
                {
                    ensure!(
                        is_valid_sql_mode(mode),
                        E::mysql(
                            1231,
                            "42000",
                            "Variable 'sql_mode' can't be set to that value"
                        )
                    );
                }
                let sess_cfg_changed = (staged.sql_mode.is_some() && mode_changed)
                    || staged.fk_checks.is_some()
                    || staged.time_zone.is_some()
                    || staged.innodb_lock_wait_timeout.is_some()
                    || staged.group_concat_max_len.is_some()
                    || staged.character_set_client.is_some()
                    || staged.character_set_connection.is_some()
                    || staged.character_set_results.is_some()
                    || staged.collation_connection.is_some();
                if sess_cfg_changed {
                    // Forward session config (including `sql_mode`) BEFORE committing any active tx
                    // (`SET autocommit=1, sql_mode=...`) so rejected settings never partially commit.
                    let sid = self.ensure_session().await?;
                    let cfg = SessionConfigReq {
                        sql_mode: mode_changed.then(|| staged.sql_mode.clone()).flatten(),
                        foreign_key_checks: staged.fk_checks,
                        time_zone: staged.time_zone.as_ref().map(|(s, _)| s.clone()),
                        innodb_lock_wait_timeout: staged.innodb_lock_wait_timeout,
                        group_concat_max_len: staged.group_concat_max_len,
                        conn_id: Some(self.vars.conn_id),
                        client_host: Some(self.peer_ip.clone()),
                        character_set_client: staged.character_set_client.clone(),
                        character_set_connection: staged.character_set_connection.clone(),
                        character_set_results: staged.character_set_results.clone(),
                        collation_connection: staged.collation_connection.clone(),
                    };
                    let applied = self
                        .up
                        .configure_session(sid, self.sid_ep.as_ref(), &cfg)
                        .await?;
                    if !applied
                        && mode_changed
                        && let Some(ref mode) = staged.sql_mode
                    {
                        self.run_sess_cmd_params(
                            "SET sql_mode = ?",
                            &[D::String(mode.clone())],
                            dur,
                        )
                        .await?;
                    }
                }
                if let Some(lid) = staged.last_insert_id {
                    self.ensure_session().await?;
                    let lsql = format!("SELECT LAST_INSERT_ID({lid})");
                    self.run_sess_cmd(&lsql, dur).await?;
                    self.sid_lid_synced = Some(lid);
                }
                if staged.commit_tx && (self.tx.is_some() || self.pending_tx.is_some()) {
                    self.end_tx(true).await?;
                }
                let set_warnings = std::mem::take(&mut staged.warnings);
                self.vars.apply_staged(staged);
                self.io.w.tz = self.vars.tz_spec.clone();
                self.io.set_timeouts(
                    Duration::from_secs(self.vars.net_read_timeout_secs.max(1)),
                    Duration::from_secs(self.vars.net_write_timeout_secs.max(1)),
                );
                if set_warnings.is_empty() {
                    self.clear_diagnostics();
                } else {
                    self.vars.warning_count = set_warnings.len() as u64;
                    self.vars.error_count = 0;
                    self.last_warnings = set_warnings;
                }
                ok_db = Some(None);
            }
            A::LocalSelect => match self.vars.eval_local_select(sql, ps)? {
                Some((m, rows)) => {
                    self.clear_diagnostics();
                    self.vars.last_affected = -1;
                    self.rs(&m, &rows, bin, more).await?;
                }
                None => {
                    let rewritten = self.vars.rewrite_proxy_vars_in_sql(sql, None)?;
                    let eff_sql = rewritten.as_deref().unwrap_or(sql);
                    let ro = !is_select_write_ext(eff_sql, self.vars.has_no_backslash_escapes());
                    if has_last_insert_id_hint(eff_sql) {
                        self.seed_insert_id().await?;
                    }
                    if !self.vars.autocommit && self.tx.is_none() && self.pending_tx.is_none() {
                        self.begin_tx_lazy(None, None, false, false).await?;
                    }
                    let o = self.opts(bin, more);
                    self.exec_up(eff_sql, ps, ro, dur, o).await?;
                }
            },
            A::ShowWarnings(errors_only) => {
                let (cols, rows) = self.build_show_warnings_rs(sql, errors_only);
                self.rs(&cols, &rows, bin, more).await?;
            }
            A::ShowCount(err) => {
                let (cols, rows) = self.build_show_count_rs(err);
                self.rs(&cols, &rows, bin, more).await?;
            }
            A::ShowVars {
                is_global,
                has_where,
            } => {
                let (cols, rows) = self
                    .fetch_show_vars_rs(sql, ps, is_global, has_where, dur)
                    .await?;
                self.clear_diagnostics();
                self.rs(&cols, &rows, bin, more).await?;
            }
            A::Upstream { f } => {
                let rewritten = self.vars.rewrite_proxy_vars_in_sql(sql, None)?;
                let eff_sql = rewritten.as_deref().unwrap_or(sql);
                let uses_insert_id = f & UP_SESS != 0 && has_last_insert_id_hint(eff_sql);
                if uses_insert_id {
                    self.seed_insert_id().await?;
                } else if f & UP_SESS != 0 {
                    self.ensure_session().await?;
                }
                let need = !self.vars.autocommit
                    && self.tx.is_none()
                    && self.pending_tx.is_none()
                    && f & UP_TX != 0;
                if f & UP_COMMIT != 0 && (self.tx.is_some() || self.pending_tx.is_some()) {
                    // H7: Validate DDL syntax via authoritative upstream `POST /v1/prepare` BEFORE
                    // implicitly committing any active transaction; fall back to local syntax check
                    // ONLY when `/v1/prepare` returns HTTP 404/405 (`Ok(None)`).
                    if f & UP_DDL != 0 {
                        let tx_ep = self.tx.as_ref().and_then(|t| t.3.as_ref());
                        let desc = self
                            .up
                            .prepare_describe(
                                &self.vars.database,
                                self.sid,
                                self.tx.as_ref().map(|t| t.0.as_str()),
                                tx_ep,
                                eff_sql,
                            )
                            .await?;
                        if desc.is_none() {
                            validate_ddl_syntax_ext(eff_sql, self.vars.has_no_backslash_escapes())?;
                        }
                    }
                    self.end_tx(true).await?;
                } else if need && f & UP_DDL == 0 {
                    self.begin_tx_lazy(None, None, false, false).await?;
                } else if self.pending_tx.is_some() && f & UP_DDL != 0 {
                    // Temporary-table DDL inside an open transaction needs a real server tx_id first.
                    self.materialize_pending_tx().await?;
                }
                let o = self.opts(bin, more);
                // Temporary DDL shares the active snapshot without committing it.
                let allow_heal = f & UP_SESS == 0;
                let eff_tpl = rewritten.is_none().then_some(route_template).flatten();
                let r = self
                    .run_q_impl(eff_sql, ps, f & UP_RO != 0, dur, allow_heal, true, eff_tpl)
                    .await?;
                if uses_insert_id && r.last_insert_id.is_none() {
                    self.sid_lid_synced = None;
                }
                self.apply_res(&r, o).await?;
            }
        }
        if let Some(db) = ok_db {
            self.vars.last_affected = 0;
            self.push_ok(more, db.as_deref());
        }
        Ok(())
    }

    fn build_show_warnings_rs(&self, sql: &str, errors_only: bool) -> (Vec<ColumnMeta>, Vec<Vec<D>>) {
        let cols: Vec<_> = "Level:VARCHAR|Code:INT UNSIGNED|Message:VARCHAR"
            .split('|')
            .map(|p| {
                let (n, t) = p.split_once(':').unwrap();
                ColumnMeta::simple(n, t)
            })
            .collect();
        let mut iter = self
            .last_warnings
            .iter()
            .filter(|w| !errors_only || w.level.eq_ignore_ascii_case("Error"))
            .map(|w| {
                vec![
                    D::String(w.level.clone()),
                    D::UInt64(u64::from(w.code)),
                    D::String(w.message.clone()),
                ]
            });
        let rows: Vec<Vec<D>> = match parse_show_warnings_limit(sql) {
            Some((offset, count)) => iter.by_ref().skip(offset).take(count).collect(),
            None => iter.collect(),
        };
        (cols, rows)
    }

    fn build_show_count_rs(&self, err: bool) -> (Vec<ColumnMeta>, Vec<Vec<D>>) {
        let (n, cnt) = if err {
            ("@@session.error_count", self.vars.error_count)
        } else {
            ("@@session.warning_count", self.vars.warning_count)
        };
        (
            vec![ColumnMeta::simple(n, "BIGINT UNSIGNED")],
            vec![vec![D::UInt64(cnt)]],
        )
    }

    async fn fetch_show_vars_rs(
        &mut self,
        sql: &str,
        ps: &[D],
        is_global: bool,
        has_where: bool,
        dur: Dur,
    ) -> Res<(Vec<ColumnMeta>, Vec<Vec<D>>)> {
        let like = parse_show_vars_like(sql, ps);
        let scope = if is_global { "GLOBAL " } else { "" };
        let sub = (!ps.is_empty())
            .then(|| {
                like.as_ref().map(|p| {
                    format!(
                        "SHOW {scope}VARIABLES LIKE '{}'",
                        escape_mysql_str(p)
                    )
                })
            })
            .flatten();
        let fwd_ps = if sub.is_some() { &[][..] } else { ps };
        let mut res = self
            .run_q_meta(sub.as_deref().unwrap_or(sql), fwd_ps, true, dur)
            .await?;
        self.vars
            .overlay_show_variables(&mut res.rows, like.as_deref(), has_where, is_global);
        Ok((res.columns, res.rows))
    }

    async fn handle_change_user(&mut self, body: &[u8]) -> Res<()> {
        self.cleanup_strict().await?;
        let (new_id, new_db, req_coll) = perform_change_user(
            &mut self.io,
            body,
            &self.auth_nonce,
            self.caps,
            &self.ctx,
            &mut self.up,
        )
        .await?;
        if let Ok(mut g) = self.ctx.conns.lock()
            && let Some(entry) = g.get_mut(&self.vars.conn_id)
        {
            entry.0 = new_id.4.clone();
            entry.1 = new_id.5.clone();
            entry.2 = new_id.3;
        }
        self.vars.reset(&new_db);
        self.vars.user = new_id.0.clone();
        self.vars.user_host = format!("{}@{}", new_id.0, self.peer_ip);
        self.vars.ro_user = new_id.3;
        self.id = new_id;
        self.lsn = 0;
        self.global_ts = 0;
        self.io.w.tz = TimeZoneSpec::Utc;
        self.io.set_timeouts(
            Duration::from_secs(self.vars.net_read_timeout_secs.max(1)),
            Duration::from_secs(self.vars.net_write_timeout_secs.max(1)),
        );
        self.has_table_locks = false;
        self.clear_diagnostics();
        self.multi = self.caps & CLIENT_MULTI_STATEMENTS != 0;
        if let Some(coll) = req_coll {
            let cs = coll.charset().to_owned();
            let cname = coll.sql_name().to_owned();
            for k in [
                "character_set_client",
                "character_set_connection",
                "character_set_results",
            ] {
                self.vars.bag.insert(k.into(), D::String(cs.clone()));
            }
            self.vars
                .bag
                .insert("collation_connection".into(), D::String(cname));
        }
        if self.ctx.cfg.eager_sql_session || self.has_custom_charset_or_collation() {
            let dur = self.ctx.cfg.durability;
            self.heal_session_if_needed(dur).await?;
        }
        let db = self.vars.database.clone();
        self.io.send_ok(self.caps, self.flags(false), Some(&db)).await
    }

    async fn handle_process_kill(&mut self, target_id: u32, is_query: bool) -> Res<()> {
        let kill_denied = || {
            E::mysql_with_kind(
                1095,
                "HY000",
                format!("You are not owner of thread {target_id}"),
                Some("forbidden".into()),
                None,
            )
        };
        let map_upstream_kill_err = |e: E| -> E {
            // Never leak cross-tenant thread existence if an older server reports "another tenant".
            if matches!(
                &e,
                E::Mysql { message, .. } if message.contains("another tenant")
            ) {
                return E::mysql_with_kind(
                    1094,
                    "HY000",
                    format!("Unknown thread id: {target_id}"),
                    Some("unknown_thread_id".into()),
                    None,
                );
            }
            if e.is_kind("forbidden") || matches!(e, E::Mysql { code: 1044 | 1095, .. }) {
                return kill_denied();
            }
            e
        };
        // F-03: Look up target in local proxy registry scoped strictly to caller's tenant.
        let local_target = if !is_query {
            self.ctx.conns.lock().ok().and_then(|g| {
                g.get(&target_id)
                    .filter(|(ten, _, _, _)| ten == &self.id.4)
                    .map(|(_, owner_principal, _, tx)| (owner_principal.clone(), tx.clone()))
            })
        } else {
            None
        };
        if let Some((owner_principal, kill_tx)) = local_target {
            let same_owner = owner_principal == self.id.5;
            if same_owner {
                let _ = kill_tx.send(true);
                let _ = self
                    .run_q_meta(
                        &format!("KILL {target_id}"),
                        &[],
                        false,
                        self.ctx.cfg.durability,
                    )
                    .await;
                self.clear_diagnostics();
                self.vars.last_affected = 0;
                self.push_ok(false, None);
                return Ok(());
            }
            // Cross-principal kill: immediately reject `ro_user` (`self.id.3`).
            if self.id.3 {
                return Err(kill_denied());
            }
            // ALWAYS authorize with upstream `KILL <target_id>` FIRST before triggering `kill_tx`!
            match self
                .run_q_meta(
                    &format!("KILL {target_id}"),
                    &[],
                    false,
                    self.ctx.cfg.durability,
                )
                .await
            {
                Ok(_) => {
                    let _ = kill_tx.send(true);
                    self.clear_diagnostics();
                    self.vars.last_affected = 0;
                    self.push_ok(false, None);
                    return Ok(());
                }
                Err(e) if e.is_kind("unknown_thread_id") || matches!(e, E::Mysql { code: 1094, .. }) => {
                    // Target proxy connection has no active upstream SQL session yet (idle local conn).
                    // Verify live upstream admin authority via `/v1/auth/me` before killing local socket.
                    let (me, _) = self.up.get_typed::<AuthMeResp>("/v1/auth/me").await?;
                    let is_ro = me.role.eq_ignore_ascii_case("read_only");
                    let can_kill_others = !is_ro
                        && (me.is_admin
                            || !me.authenticated
                            || (me.grants.is_empty() && me.rbac_roles.is_empty()));
                    if !can_kill_others {
                        return Err(kill_denied());
                    }
                    let _ = kill_tx.send(true);
                    self.clear_diagnostics();
                    self.vars.last_affected = 0;
                    self.push_ok(false, None);
                    return Ok(());
                }
                Err(e) => return Err(map_upstream_kill_err(e)),
            }
        }
        // Fallback: route to upstream SQL `KILL [QUERY] <id>`.
        // Upstream emits structured `DbError::UnknownThreadId` (errno 1094, kind "unknown_thread_id").
        let sql = if is_query {
            format!("KILL QUERY {target_id}")
        } else {
            format!("KILL {target_id}")
        };
        self.run_q_meta(&sql, &[], false, self.ctx.cfg.durability)
            .await
            .map_err(map_upstream_kill_err)?;
        self.clear_diagnostics();
        self.vars.last_affected = 0;
        self.push_ok(false, None);
        Ok(())
    }

    async fn handle_load_data_local(&mut self, sql: &str, more: bool) -> Res<()> {
        ensure!(
            self.ctx.cfg.local_infile && self.caps & CLIENT_LOCAL_FILES != 0,
            E::mysql(
                3948,
                "42000",
                "Loading local data is disabled; CLIENT_LOCAL_FILES not negotiated"
            )
        );
        let spec = parse_load_data_local(sql)?;
        // F-11: Reject LOAD DATA upfront when effective read-only mode is active
        // (`ro_user`, active read-only tx, or session/next `transaction_read_only`).
        let eff_ro = self.id.3
            || self
                .tx
                .as_ref()
                .map(|t| t.1)
                .or_else(|| self.pending_tx.map(|(_, ro, _)| ro))
                .unwrap_or_else(|| self.vars.next_ro.unwrap_or(self.vars.tx_ro));
        ensure!(
            !eff_ro,
            E::mysql(
                1792,
                "25006",
                "Cannot execute statement in a READ ONLY transaction."
            )
        );
        // Build static INSERT target column list once from `spec.columns` + `spec.set_clauses`.
        let mut col_plan: Vec<(String, Option<usize>, Option<String>)> = Vec::new();
        let mut user_var_indices: Vec<(String, usize)> = Vec::new();
        for (idx, target) in spec.columns.iter().enumerate() {
            match target {
                LoadColTarget::Column(c) => col_plan.push((c.clone(), Some(idx), None)),
                LoadColTarget::UserVar(vn) => user_var_indices.push((vn.clone(), idx)),
            }
        }
        for (set_col, expr_sql) in &spec.set_clauses {
            if let Some(existing) = col_plan
                .iter_mut()
                .find(|(c, _, _)| c.eq_ignore_ascii_case(set_col))
            {
                existing.1 = None;
                existing.2 = Some(expr_sql.clone());
            } else {
                col_plan.push((set_col.clone(), None, Some(expr_sql.clone())));
            }
        }
        let has_explicit_plan = !col_plan.is_empty();
        let col_list = if has_explicit_plan {
            let qs: Vec<String> = col_plan
                .iter()
                .map(|(c, _, _)| format!("`{}`", c.replace('`', "``")))
                .collect();
            format!(" ({})", qs.join(", "))
        } else {
            String::new()
        };
        let verb = if spec.replace {
            "REPLACE INTO"
        } else if spec.ignore {
            "INSERT IGNORE INTO"
        } else {
            "INSERT INTO"
        };

        // Send LOCAL INFILE Request (`0xFB <filename>`) to client and flush immediately.
        self.io.w.write_local_infile_req(&spec.filename);
        self.io.flush().await?;

        // H8 / F-06: Stream incoming `0xFB` packets in bounded `BytesMut` + incremental `parse -> flush`
        // (never materializing more than `max_rows_per_chunk` rows in `pending_rows` per iteration!),
        // enforce `net_read_timeout` on EVERY packet read, and wrap multi-chunk autocommit inserts in
        // one atomic transaction rolled back BEFORE draining on error.
        let pkt_max = self.ctx.cfg.max_allowed_packet;
        let single_line_cap = pkt_max.max(64 * 1024 * 1024);
        let dur = self.ctx.cfg.durability;
        let auto_tx = self.vars.autocommit && self.tx.is_none() && self.pending_tx.is_none();
        let mut started_auto_tx = false;
        let mut eof_seen = false;
        let mut line_buf = BytesMut::with_capacity(64 * 1024);
        let mut skipped = 0usize;
        let mut expected_ncols: Option<usize> =
            (!spec.columns.is_empty()).then_some(spec.columns.len());
        let mut pending_rows: Vec<Vec<D>> = Vec::new();
        let mut total_affected = 0u64;
        let mut last_lid = 0u64;

        let load_res: Res<()> = async {
            loop {
                let chunk = self.io.read_packet_timed(pkt_max).await?;
                if chunk.is_empty() {
                    eof_seen = true;
                } else {
                    ensure!(
                        line_buf.len().saturating_add(chunk.len()) <= single_line_cap,
                        E::too_large(single_line_cap)
                    );
                    line_buf.extend_from_slice(&chunk);
                }

                // F-06: Incremental `parse -> flush` loop bounded by `max_rows_per_chunk` so a single
                // 64 MiB packet of short rows never amplifies into ~3.3 GiB inside `pending_rows`.
                loop {
                    let max_rows_this_step = if has_explicit_plan {
                        (1024usize / col_plan.len().max(1)).clamp(1, 256)
                    } else if let Some(nc) = expected_ncols {
                        (1024usize / nc.max(1)).clamp(1, 256)
                    } else {
                        // Probe first row to discover column width before batching.
                        1
                    };
                    let prev_len = pending_rows.len();
                    let consumed = parse_delimited_chunk_slice(
                        &line_buf,
                        &mut skipped,
                        &spec,
                        eof_seen,
                        max_rows_this_step,
                        &mut pending_rows,
                    )?;
                    if consumed > 0 {
                        line_buf.advance(consumed);
                    }

                    // Validate column widths on newly parsed rows.
                    for r in &pending_rows[prev_len..] {
                        let nc = match expected_ncols {
                            Some(n) => n,
                            None => {
                                ensure!(!r.is_empty(), E::syntax("LOAD DATA row has zero columns"));
                                expected_ncols = Some(r.len());
                                r.len()
                            }
                        };
                        ensure!(
                            r.len() == nc,
                            E::mysql(
                                1261,
                                "01000",
                                format!("Row column count mismatch: expected {nc}, got {}", r.len())
                            )
                        );
                    }
                    let out_cols = if has_explicit_plan {
                        col_plan.len()
                    } else {
                        expected_ncols.unwrap_or(1)
                    };
                    let max_rows_per_chunk = (1024usize / out_cols.max(1)).clamp(1, 256);

                    while !pending_rows.is_empty()
                        && (pending_rows.len() >= max_rows_per_chunk || (eof_seen && line_buf.is_empty()))
                    {
                        if !started_auto_tx {
                            if auto_tx {
                                // F-11: Pass `None` so session/next `transaction_read_only` is honored.
                                self.begin_tx(None, None).await?;
                                started_auto_tx = true;
                            } else if !self.vars.autocommit
                                && self.tx.is_none()
                                && self.pending_tx.is_none()
                            {
                                self.begin_tx_lazy(None, None, false, false).await?;
                            }
                        }
                        let take_n = pending_rows.len().min(max_rows_per_chunk);
                        let batch: Vec<Vec<D>> = pending_rows.drain(..take_n).collect();
                        let mut ins_sql = format!("{verb} {}{col_list} VALUES ", spec.table);
                        let mut params = Vec::with_capacity(batch.len() * out_cols);
                        for (ri, row) in batch.iter().enumerate() {
                            if ri > 0 {
                                ins_sql.push(',');
                            }
                            ins_sql.push('(');
                            if has_explicit_plan {
                                let mut row_vars: HashMap<&str, &D> =
                                    HashMap::with_capacity(user_var_indices.len());
                                for (vn, idx) in &user_var_indices {
                                    if let Some(d) = row.get(*idx) {
                                        row_vars.insert(vn.as_str(), d);
                                    }
                                }
                                for (ci, (_, src_idx, set_expr)) in col_plan.iter().enumerate() {
                                    if ci > 0 {
                                        ins_sql.push(',');
                                    }
                                    if let Some(expr) = set_expr {
                                        let rendered = substitute_load_set_expr(
                                            expr,
                                            &row_vars,
                                            &self.vars,
                                            &mut params,
                                        );
                                        ins_sql.push_str(&rendered);
                                    } else if let Some(idx) = src_idx {
                                        ins_sql.push('?');
                                        params.push(row.get(*idx).cloned().unwrap_or(D::Null));
                                    } else {
                                        ins_sql.push_str("NULL");
                                    }
                                }
                            } else {
                                for (ci, val) in row.iter().enumerate() {
                                    if ci > 0 {
                                        ins_sql.push(',');
                                    }
                                    ins_sql.push('?');
                                    params.push(val.clone());
                                }
                            }
                            ins_sql.push(')');
                        }
                        let r = self.run_q(&ins_sql, &params, false, dur).await?;
                        total_affected = total_affected.saturating_add(r.rows_affected);
                        if let Some(lid) = r.last_insert_id {
                            last_lid = lid;
                            self.vars.last_insert_id = lid;
                        }
                    }

                    if (consumed == 0 && pending_rows.len() < max_rows_per_chunk)
                        || (line_buf.is_empty() && pending_rows.is_empty())
                    {
                        break;
                    }
                }
                if eof_seen {
                    break;
                }
            }
            if started_auto_tx {
                self.end_tx(true).await?;
            }
            Ok(())
        }
        .await;

        if let Err(err) = load_res {
            // F-06: Roll back `started_auto_tx` IMMEDIATELY BEFORE draining remaining client packets
            // so write locks and MVCC snapshots are never pinned while waiting for client EOF.
            if started_auto_tx {
                let _ = self.end_tx(false).await;
            }
            // Drain remaining client `0xFB` file packets until empty EOF packet so wire stays synced,
            // bounded by `net_read_timeout`, packet count, and total byte cap. Propagate any fatal
            // framing/timeout/cap error so the connection closes cleanly instead of desyncing.
            if !eof_seen && !err.is_fatal() {
                const MAX_DRAIN_PACKETS: usize = 64;
                let max_drain_bytes: usize = pkt_max.min(16 * 1024 * 1024);
                let mut drained_pkts = 0usize;
                let mut drained_bytes = 0usize;
                loop {
                    match self.io.read_packet_timed(pkt_max).await {
                        Ok(rem) => {
                            if rem.is_empty() {
                                break;
                            }
                            drained_pkts += 1;
                            drained_bytes = drained_bytes.saturating_add(rem.len());
                            if drained_pkts > MAX_DRAIN_PACKETS || drained_bytes > max_drain_bytes {
                                return Err(E::fatal(
                                    1153,
                                    "08S01",
                                    format!(
                                        "LOAD DATA error drain limit exceeded; closing connection ({err})"
                                    ),
                                ));
                            }
                        }
                        Err(drain_err) => {
                            if drain_err.is_fatal() {
                                return Err(drain_err);
                            }
                            return Err(E::fatal(
                                1047,
                                "08S01",
                                format!("LOAD DATA drain framing error ({drain_err}); closing connection"),
                            ));
                        }
                    }
                }
            }
            return Err(err);
        }

        self.clear_diagnostics();
        self.vars.last_affected = total_affected as i64;
        let f = self.flags(more);
        self.io.w.ok_ex(self.caps, total_affected, last_lid, f, 0, None);
        Ok(())
    }

    async fn handle_field_list(&mut self, body: &[u8]) -> Res<()> {
        let mut pos = 0;
        let tbl = utf8(read_nul_bytes(body, &mut pos)?)?;
        let wc = std::str::from_utf8(body.get(pos..).unwrap_or(&[]))
            .unwrap_or("%")
            .trim_end_matches('\0');
        let pat = if wc.is_empty() { "%" } else { wc };
        let sql = format!("SHOW FULL COLUMNS FROM `{}`", tbl.replace('`', "``"));
        let res = self.run_q_meta(&sql, &[], true, self.ctx.cfg.durability).await?;
        let col_idx = |target: &str, fallback: usize| {
            res.columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(target))
                .unwrap_or(fallback)
        };
        let (i_field, i_type, i_null, i_key, i_def, i_extra) = (
            col_idx("Field", 0),
            col_idx("Type", 1),
            col_idx("Null", 2),
            col_idx("Key", 3),
            col_idx("Default", 4),
            col_idx("Extra", 5),
        );
        let (f, schema) = (self.flags(false), self.vars.database.clone());
        for row in &res.rows {
            let cn = row.get(i_field).and_then(D::as_str).unwrap_or("");
            if !sql_like_ci(cn, pat) {
                continue;
            }
            let ct = row.get(i_type).and_then(D::as_str).unwrap_or("VARCHAR");
            let def = row
                .get(i_def)
                .filter(|d| !d.is_null())
                .and_then(D::to_string_lossy);
            let mut ty = col_ty_from_simpledb(ct, &[], 0);
            if row
                .get(i_null)
                .and_then(D::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("NO"))
            {
                ty.1 |= NOT_NULL_FLAG;
            }
            match row.get(i_key).and_then(D::as_str).unwrap_or("") {
                k if k.eq_ignore_ascii_case("PRI") => ty.1 |= PRI_KEY_FLAG,
                k if k.eq_ignore_ascii_case("UNI") => ty.1 |= UNIQUE_KEY_FLAG,
                k if k.eq_ignore_ascii_case("MUL") => ty.1 |= MULTIPLE_KEY_FLAG,
                _ => {}
            }
            if row
                .get(i_extra)
                .and_then(D::as_str)
                .is_some_and(|s| s.to_ascii_lowercase().contains("auto_increment"))
            {
                ty.1 |= AUTO_INCREMENT_FLAG;
            }
            self.io.w.col((&schema, tbl, cn), ty, Some(def.as_deref()));
        }
        self.io.w.rowset_eof(self.caps, f);
        self.io.flush().await
    }

    async fn handle_prepare(&mut self, sql: &str) -> Res<()> {
        let ok = self.stmts.len() < self.ctx.cfg.max_prepared_stmts_per_conn;
        ensure!(ok, E::mysql(1461, "42000", "max_prepared_stmt_count"));
        let no_bs = self.vars.has_no_backslash_escapes();
        let stmts = split_sql_statements_ext(sql, no_bs);
        ensure!(stmts.len() == 1, E::syntax("PREPARE expects 1 stmt"));
        let single = stmts[0].to_string();
        let sql_budget = self.ctx.cfg.max_allowed_packet.min(16 * 1024 * 1024);
        ensure!(
            self.prep_sql_bytes.saturating_add(single.len()) <= sql_budget,
            E::mysql(
                1461,
                "42000",
                "prepared statement SQL memory limit exceeded"
            )
        );
        let act = classify_statement_ext(&single, no_bs)?;
        let np = count_placeholders_ext(&single, no_bs);
        let ok = np <= u16::MAX as usize;
        ensure!(ok, E::mysql(1390, "HY000", "too many ?"));
        let (plan, columns, route_template) = match act {
            A::Upstream { .. } => {
                let rewritten = self.vars.rewrite_proxy_vars_in_sql(&single, None)?;
                let desc_sql = rewritten.as_deref().unwrap_or(&single);
                let tx_ep = self.tx.as_ref().and_then(|t| t.3.as_ref());
                match self
                    .up
                    .prepare_describe(
                        &self.vars.database,
                        self.sid,
                        self.tx.as_ref().map(|t| t.0.as_str()),
                        tx_ep,
                        desc_sql,
                    )
                    .await?
                {
                    Some(desc) => (
                        act,
                        desc.columns,
                        rewritten.is_none().then_some(desc.route_template).flatten(),
                    ),
                    None => (validate_prepared_sql_ext(&single, no_bs)?, Vec::new(), None),
                }
            }
            A::LocalSelect => match self.vars.describe_local_select_cols(&single)? {
                Some(cols) => (act, cols, None),
                None => {
                    let rewritten = self.vars.rewrite_proxy_vars_in_sql(&single, None)?;
                    let desc_sql = rewritten.as_deref().unwrap_or(&single);
                    let tx_ep = self.tx.as_ref().and_then(|t| t.3.as_ref());
                    match self
                        .up
                        .prepare_describe(
                            &self.vars.database,
                            self.sid,
                            self.tx.as_ref().map(|t| t.0.as_str()),
                            tx_ep,
                            desc_sql,
                        )
                        .await?
                    {
                        Some(desc) => (
                            act,
                            desc.columns,
                            rewritten.is_none().then_some(desc.route_template).flatten(),
                        ),
                        None => (validate_prepared_sql_ext(&single, no_bs)?, Vec::new(), None),
                    }
                }
            },
            A::ShowVars { .. } => (
                act,
                vec![
                    ColumnMeta::simple("Variable_name", "VARCHAR"),
                    ColumnMeta::simple("Value", "VARCHAR"),
                ],
                None,
            ),
            A::ShowWarnings(_) => (
                act,
                vec![
                    ColumnMeta::simple("Level", "VARCHAR"),
                    ColumnMeta::simple("Code", "INT UNSIGNED"),
                    ColumnMeta::simple("Message", "VARCHAR"),
                ],
                None,
            ),
            A::ShowCount(err) => (
                act,
                vec![ColumnMeta::simple(
                    if err {
                        "@@session.error_count"
                    } else {
                        "@@session.warning_count"
                    },
                    "BIGINT UNSIGNED",
                )],
                None,
            ),
            other => (other, Vec::new(), None),
        };
        let mut id = self.next_stmt.max(1);
        while self.stmts.contains_key(&id) {
            id = id.wrapping_add(1).max(1);
        }
        self.next_stmt = id.wrapping_add(1).max(1);
        self.prep_sql_bytes = self.prep_sql_bytes.saturating_add(single.len());
        let ps = PreparedStmt(
            Arc::new((single, plan, route_template)),
            np,
            vec![],
            HashMap::new(),
            None,
        );
        self.stmts.insert(id, ps);
        self.ctx.metrics.add(7, 1);
        let nc = columns.len().min(u16::MAX as usize) as u16;
        let (i, c, p) = (id.to_le_bytes(), nc.to_le_bytes(), (np as u16).to_le_bytes());
        let f = [0, i[0], i[1], i[2], i[3], c[0], c[1], p[0], p[1], 0, 0, 0];
        self.io.w.frame(&f);
        let fl = self.flags(false);
        if np > 0 {
            let ty = (MYSQL_TYPE_VAR_STRING, 0, 1020, 0);
            for _ in 0..np {
                self.io.w.col(("", "", "?"), ty, None);
            }
            self.io.w.eof_if(self.caps, fl);
        }
        if nc > 0 {
            let db = self.vars.database.clone();
            for col in columns.iter().take(nc as usize) {
                let mut ty = col_ty_from_simpledb(&col.data_type, &[], 0);
                if ty.0 == MYSQL_TYPE_NULL {
                    ty = (MYSQL_TYPE_VAR_STRING, 0, 1020, 0);
                }
                self.io.w.col_rich(&db, col, ty, None);
            }
            self.io.w.eof_if(self.caps, fl);
        }
        self.io.flush().await
    }

    fn open_buffered_cursor(
        &mut self,
        stmt_id: u32,
        db: &str,
        cols: &[ColumnMeta],
        rows: Vec<Vec<D>>,
        warnings_count: u16,
    ) -> Res<()> {
        // F-08: Enforce per-connection AND global buffered cursor memory limits BEFORE writing wire header.
        let est_bytes = approx_cursor_rows_bytes(&rows);
        let conn_cap = self.ctx.cfg.max_buffered_cursor_bytes_per_conn;
        ensure!(
            self.buffered_cursor_bytes.saturating_add(est_bytes) <= conn_cap,
            E::mysql(
                1105,
                "HY000",
                format!("per-connection buffered cursor memory limit exceeded ({conn_cap} bytes)")
            )
        );
        let global_cap = self.ctx.cfg.max_buffered_cursor_bytes_global;
        self.ctx
            .buffered_cursor_bytes
            .try_update(AcqRel, Acquire, |cur| {
                cur.checked_add(est_bytes).filter(|&n| n <= global_cap)
            })
            .map_err(|_| {
                E::mysql(
                    1105,
                    "HY000",
                    format!("global buffered cursor memory limit exceeded ({global_cap} bytes)"),
                )
            })?;
        let global_guard = BufferedCursorMemGuard {
            global: self.ctx.buffered_cursor_bytes.clone(),
            bytes: est_bytes,
        };
        self.vars.last_affected = -1;
        let fl = self.flags(false);
        let defs = self
            .io
            .w
            .write_cursor_header(db, self.caps, fl, warnings_count, cols, &rows, false);
        let exhausted = rows.is_empty();
        if let Some(st) = self.stmts.get_mut(&stmt_id) {
            let prev_b = st.4.take().map_or(0, |c| c.buffered_bytes);
            self.buffered_cursor_bytes = self
                .buffered_cursor_bytes
                .saturating_sub(prev_b)
                .saturating_add(est_bytes);
            st.4 = Some(StmtCursor {
                defs,
                source: CursorSource::Buffered { rows, pos: 0 },
                exhausted,
                warnings_count,
                last_active: Instant::now(),
                buffered_bytes: est_bytes,
                _global_mem: Some(global_guard),
            });
        }
        Ok(())
    }

    async fn exec_cursor_open(
        &mut self,
        stmt_id: u32,
        sql: &str,
        act: A,
        params: &[D],
        route_template: Option<&simpledb_common::native::RouteTemplate>,
    ) -> Res<()> {
        // F-08: Reap expired cursors and enforce `max_open_cursors_per_conn`.
        self.reap_idle_cursors();
        let open_cursors = self.stmts.values().filter(|s| s.4.is_some()).count();
        ensure!(
            open_cursors < self.ctx.cfg.max_open_cursors_per_conn,
            E::mysql(
                1461,
                "HY000",
                format!(
                    "too many open cursors on connection (max {})",
                    self.ctx.cfg.max_open_cursors_per_conn
                )
            )
        );
        let dur = self.ctx.cfg.durability;
        // H3: Intercepted resultset-producing actions (`ShowVars`, `ShowWarnings`, `ShowCount`,
        // `LocalSelect`) MUST execute through proxy interception and wrap cleanly in buffered cursors.
        match act {
            A::ShowVars {
                is_global,
                has_where,
            } => {
                let (cols, rows) = self
                    .fetch_show_vars_rs(sql, params, is_global, has_where, dur)
                    .await?;
                self.clear_diagnostics();
                return self.open_buffered_cursor(stmt_id, "", &cols, rows, 0);
            }
            A::ShowWarnings(errors_only) => {
                let (cols, rows) = self.build_show_warnings_rs(sql, errors_only);
                return self.open_buffered_cursor(stmt_id, "", &cols, rows, 0);
            }
            A::ShowCount(err) => {
                let (cols, rows) = self.build_show_count_rs(err);
                return self.open_buffered_cursor(stmt_id, "", &cols, rows, 0);
            }
            A::LocalSelect => {
                if self.sid_lid_synced.is_none() && has_last_insert_id_hint(sql) {
                    let r = self.run_sess_cmd("SELECT LAST_INSERT_ID()", dur).await?;
                    let id = match r.rows.first().and_then(|row| row.first()) {
                        Some(D::UInt64(v)) => *v,
                        Some(D::Int64(v)) if *v >= 0 => *v as u64,
                        _ => return Err(E::proto("invalid LAST_INSERT_ID() response")),
                    };
                    self.vars.last_insert_id = id;
                    self.sid_lid_synced = Some(id);
                }
                if let Some((cols, rows)) = self.vars.eval_local_select(sql, params)? {
                    self.clear_diagnostics();
                    return self.open_buffered_cursor(stmt_id, "", &cols, rows, 0);
                }
            }
            _ => {}
        }
        let rewritten = self.vars.rewrite_proxy_vars_in_sql(sql, None)?;
        let eff_sql = rewritten.as_deref().unwrap_or(sql);
        let no_bs = self.vars.has_no_backslash_escapes();
        let (ro, up_sess) = match act {
            A::Upstream { f } => (f & UP_RO != 0, f & UP_SESS != 0),
            A::LocalSelect => (
                !is_select_write_ext(eff_sql, no_bs),
                has_last_insert_id_hint(eff_sql),
            ),
            _ => (false, false),
        };
        if up_sess && has_last_insert_id_hint(eff_sql) {
            self.seed_insert_id().await?;
        } else if up_sess {
            self.ensure_session().await?;
        }
        let mut implicit_lazy = false;
        if !self.vars.autocommit && self.tx.is_none() && self.pending_tx.is_none() {
            self.begin_tx_lazy(None, None, false, false).await?;
            implicit_lazy = true;
        }
        let pending_explicit = self.pending_tx.is_some_and(|(_, _, exp)| exp);
        if self.pending_tx.is_some() {
            self.materialize_pending_tx().await?;
        }
        // Try backpressured streaming `/v1/query/stream` first when read-only!
        if ro {
            let req = self.qreq(eff_sql, params, true, dur);
            let stream_opt = match self.up.query_stream(&req).await {
                Ok(v) => v,
                Err(e) => {
                    // F-08: Route `query_stream` errors through tx-state cleanup so deadlocks/aborts
                    // never leave stale `self.tx` / `SERVER_STATUS_IN_TRANS`.
                    self.handle_query_err_tx_state(implicit_lazy, pending_explicit, &e)
                        .await;
                    return Err(e);
                }
            };
            if let Some(mut reader) = stream_opt {
                self.observe(&reader.meta, reader.lsn);
                if reader.columns.is_empty() {
                    self.clear_diagnostics();
                    self.vars.last_affected = reader.rows_affected as i64;
                    let fl = self.flags(false);
                    self.io
                        .w
                        .ok_ex(self.caps, reader.rows_affected, 0, fl, 0, None);
                    return Ok(());
                }
                let exhausted = match reader.peek_first().await {
                    Ok(v) => v.is_none(),
                    Err(e) => {
                        self.handle_query_err_tx_state(implicit_lazy, pending_explicit, &e)
                            .await;
                        return Err(e);
                    }
                };
                self.last_warnings = reader.meta.warnings.clone();
                self.vars.warning_count = self.last_warnings.len() as u64;
                self.vars.error_count = 0;
                self.vars.last_affected = -1;
                let db = self.vars.database.clone();
                let fl = self.flags(false);
                let warn_cnt = self.last_warnings.len().min(u16::MAX as usize) as u16;
                // H2: `streaming = true` ensures empty/`"ANY"` columns emit safe `MYSQL_TYPE_VAR_STRING`
                // instead of locking `MYSQL_TYPE_NULL` or guessing `LONGLONG` from row 0!
                let defs = self.io.w.write_cursor_header(
                    &db,
                    self.caps,
                    fl,
                    warn_cnt,
                    &reader.columns,
                    &[],
                    true,
                );
                if let Some(st) = self.stmts.get_mut(&stmt_id) {
                    let prev_b = st.4.take().map_or(0, |c| c.buffered_bytes);
                    self.buffered_cursor_bytes = self.buffered_cursor_bytes.saturating_sub(prev_b);
                    st.4 = Some(StmtCursor {
                        defs,
                        source: CursorSource::Stream(Box::new(reader)),
                        exhausted,
                        warnings_count: warn_cnt,
                        last_active: Instant::now(),
                        buffered_bytes: 0,
                        _global_mem: None,
                    });
                }
                return Ok(());
            }
        }
        // Fallback: buffered upstream cursor via `/v1/query`
        let eff_tpl = rewritten.is_none().then_some(route_template).flatten();
        let r = self
            .run_q_impl(eff_sql, params, ro, dur, true, true, eff_tpl)
            .await?;
        if r.columns.is_empty() {
            let o = self.opts(true, false);
            return self.apply_res(&r, o).await;
        }
        self.last_warnings = r.warnings.clone();
        self.vars.warning_count = r.warnings.len() as u64;
        self.vars.error_count = 0;
        let db = self.vars.database.clone();
        let warn_cnt = r.warnings.len().min(u16::MAX as usize) as u16;
        self.open_buffered_cursor(stmt_id, &db, &r.columns, r.rows, warn_cnt)
    }

    async fn handle_stmt_fetch(&mut self, body: &[u8]) -> Res<()> {
        ensure!(body.len() >= 8, E::proto("truncated COM_STMT_FETCH"));
        let stmt_id = u32_le(&body[0..4])?;
        let num_rows = u32_le(&body[4..8])? as usize;
        let mut cursor = {
            let st = self
                .stmts
                .get_mut(&stmt_id)
                .ok_or_else(|| E::mysql(1243, "HY000", format!("Unknown stmt ({stmt_id})")))?;
            st.4.take()
                .ok_or_else(|| E::mysql(1325, "24000", format!("Cursor is not open for stmt ({stmt_id})")))?
        };
        let warn_cnt = cursor.warnings_count;
        let fetch_res: Res<bool> = async {
            if cursor.exhausted || num_rows == 0 {
                return Ok(cursor.exhausted);
            }
            const FETCH_STREAM_CHUNK: usize = 256;
            match &mut cursor.source {
                CursorSource::Stream(reader) => {
                    let mut remaining = num_rows;
                    let mut exhausted = false;
                    while remaining > 0 && !exhausted {
                        let want = remaining.min(FETCH_STREAM_CHUNK);
                        let (rows, ex) = reader.fetch_rows(want).await?;
                        remaining = remaining.saturating_sub(rows.len());
                        exhausted = ex || rows.is_empty();
                        for row in &rows {
                            self.io.w.write_cursor_row(&cursor.defs, row)?;
                            self.io.flush_if_large().await?;
                        }
                    }
                    cursor.exhausted = exhausted;
                    Ok(exhausted)
                }
                CursorSource::Buffered { rows, pos } => {
                    let end = (*pos).saturating_add(num_rows).min(rows.len());
                    for row in &rows[*pos..end] {
                        self.io.w.write_cursor_row(&cursor.defs, row)?;
                        self.io.flush_if_large().await?;
                    }
                    *pos = end;
                    let ex = *pos >= rows.len();
                    cursor.exhausted = ex;
                    Ok(ex)
                }
            }
        }
        .await;
        cursor.last_active = Instant::now();
        if let Some(st) = self.stmts.get_mut(&stmt_id) {
            st.4 = Some(cursor);
        } else {
            self.buffered_cursor_bytes = self
                .buffered_cursor_bytes
                .saturating_sub(cursor.buffered_bytes);
        }
        let exhausted = fetch_res?;
        let fl = self.flags(false) | if exhausted { SERVER_STATUS_LAST_ROW_SENT } else { 0 };
        self.io.w.rowset_eof_ex(self.caps, fl, warn_cnt);
        self.io.flush().await
    }

    async fn handle_execute(&mut self, body: &[u8]) -> Res<()> {
        let start = Instant::now();
        let stmt_id_opt = (body.len() >= 4).then(|| u32_le(body).ok()).flatten();
        let extracted_tp = stmt_id_opt
            .and_then(|id| self.stmts.get(&id))
            .and_then(|st| extract_sqlcommenter_traceparent(&st.0.0));
        let tc = ProxyTraceCtx::from_optional_traceparent(
            extracted_tp.as_deref(),
            self.ctx.otel.sample_ratio(),
            self.ctx.otel.is_enabled(),
        );
        let child_tp = tc.child_traceparent();
        let res = PROXY_TRACEPARENT
            .scope(child_tp, async {
                ensure!(body.len() >= 9, E::proto("truncated EXECUTE"));
                let id = u32_le(body)?;
                let exec_flags = body[4];
                let e = || E::mysql(1243, "HY000", format!("Unknown stmt ({id})"));
                let st = self.stmts.get_mut(&id).ok_or_else(e)?;
                let freed_cur = st.4.take().map_or(0, |c| c.buffered_bytes); // Close any previous cursor on re-execute.
                let (compiled, long) = (Arc::clone(&st.0), std::mem::take(&mut st.3));
                let freed: usize = long.values().map(|v| v.len().saturating_add(64)).sum();
                self.long_data_bytes = self.long_data_bytes.saturating_sub(freed);
                self.buffered_cursor_bytes = self.buffered_cursor_bytes.saturating_sub(freed_cur);
                let params = decode_binary_params_with_tz(
                    body,
                    &mut 9,
                    st.1,
                    &mut st.2,
                    &long,
                    &self.vars.tz_spec,
                )?;
                // H3: Only open a cursor for result-producing actions; all non-resultset actions
                // (`Set`, `UseDb`, `TxBegin`, `TxEnd`, `LockTables`, `UnlockTables`, `LoadDataLocal`,
                // `Kill`, DML/DDL) MUST go through `exec_action` so proxy state is never bypassed.
                let no_bs = self.vars.has_no_backslash_escapes();
                let use_cursor = exec_flags & CURSOR_TYPE_READ_ONLY != 0
                    && match compiled.1 {
                        A::LocalSelect
                        | A::ShowVars { .. }
                        | A::ShowWarnings(_)
                        | A::ShowCount(_) => true,
                        A::Upstream { .. } => is_cursor_eligible_upstream_ext(&compiled.0, no_bs),
                        _ => false,
                    };
                if use_cursor {
                    self.exec_cursor_open(id, &compiled.0, compiled.1, &params, compiled.2.as_ref())
                        .await?;
                } else {
                    self.exec_action_with_route(
                        &compiled.0,
                        compiled.1,
                        &params,
                        true,
                        false,
                        compiled.2.as_ref(),
                    )
                    .await?;
                }
                self.io.flush().await
            })
            .await;
        let us = start.elapsed().as_micros() as u64;
        let ms = us as f64 / 1000.0;
        self.ctx.metrics.record_query(true, res.is_ok(), us);
        let is_slow = ms >= self.ctx.cfg.slow_query_threshold_ms as f64;
        if is_slow {
            self.ctx.metrics.record_slow_query();
            let stmt_sql_hint: String = stmt_id_opt
                .and_then(|id| self.stmts.get(&id))
                .map(|st| {
                    let (_, norm) = simpledb_common::observability::normalize_sql_digest(&st.0.0);
                    norm.chars().take(512).collect()
                })
                .unwrap_or_default();
            tracing::warn!(
                target: "simpledb_mysql_proxy::slow_query",
                conn_id = self.vars.conn_id,
                user = %self.id.0,
                tenant = %self.id.4,
                database = %self.vars.database,
                trace_id = tc.trace_id_str(),
                duration_ms = ms,
                ok = res.is_ok(),
                sql = %stmt_sql_hint,
                "MySQL proxy slow prepared statement execution"
            );
        }
        let err_msg = res.as_ref().err().map(ToString::to_string);
        self.ctx.otel.record(&tc, "mysql.execute", res.is_ok(), is_slow, || {
            let mut attrs = vec![
                ("db.system", "mysql".into()),
                ("db.tenant", self.id.4.clone()),
                ("db.name", self.vars.database.clone()),
                ("mysql.protocol", "binary".into()),
                ("mysql.conn_id", self.vars.conn_id.to_string()),
            ];
            if let Some(m) = err_msg {
                attrs.push(("error.message", m));
            }
            attrs
        });
        res
    }
}

fn is_batchable(a: A) -> bool {
    matches!(a, A::Upstream { f } if f != 0 && f & (UP_DDL | UP_COMMIT | UP_SESS | UP_NO_BATCH) == 0)
}
fn find_tx_batch_end(acts: &[A], begin: usize) -> Option<usize> {
    let lim = (begin + 1 + MAX_BATCH).min(acts.len());
    for (j, &a) in acts.iter().enumerate().take(lim).skip(begin + 1) {
        match a {
            A::TxEnd(true, false) if j > begin + 1 => return Some(j),
            x if is_batchable(x) => {}
            _ => return None,
        }
    }
    None
}
