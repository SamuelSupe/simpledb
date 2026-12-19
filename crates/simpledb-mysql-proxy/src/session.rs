use crate::ServerCtx;
use crate::auth::{AuthenticatedIdentity, MysqlStream, perform_handshake};
use crate::config::{ProxyError as E, ProxyResult as Res, ensure};
use crate::interceptor::{
    ProxyAction as A, SessionVars, UP_COMMIT, UP_DDL, UP_RO, UP_SESS, UP_TX, classify_statement,
    count_placeholders, parse_show_vars_like, parse_tx_begin, parse_use, split_sql_statements,
    sql_like_ci, validate_prepared_sql,
};
use crate::protocol::*;
use crate::upstream::{QueryReq, RespMeta, UpstreamClient, UpstreamQueryResult as UpRes, dur_s};
use reqwest::Method;
use serde_json::{Value, json};
use simpledb_common::{
    ColumnMeta, Datum as D, Durability as Dur, IsolationLevel as Iso, Lsn, ReadPreference,
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::{Duration, Instant},
};
use tokio::{net::TcpStream, sync::watch};
use uuid::Uuid;

const MAX_BATCH: usize = 512;
fn u32_le(b: &[u8]) -> Res<u32> {
    let s = b.get(0..4).ok_or_else(|| E::proto("truncated"))?;
    Ok(u32::from_le_bytes(s.try_into().unwrap()))
}
fn utf8(b: &[u8]) -> Res<&str> {
    std::str::from_utf8(b).map_err(|_| E::syntax("invalid UTF-8"))
}

struct PreparedStmt(
    Arc<(String, A)>,
    usize,
    Vec<(u8, u8)>,
    HashMap<u16, Vec<u8>>,
);
struct ConnState {
    io: PacketIo<MysqlStream>,
    ctx: Arc<ServerCtx>,
    up: UpstreamClient,
    id: AuthenticatedIdentity,
    caps: u32,
    multi: bool,
    vars: SessionVars,
    lsn: Lsn,
    global_ts: u64,
    sid: Option<Uuid>,
    tx: Option<(String, bool)>,
    next_stmt: u32,
    stmts: HashMap<u32, PreparedStmt>,
}

type Sd = watch::Receiver<bool>;
type Ctx = Arc<ServerCtx>;
pub(crate) async fn handle_connection(t: TcpStream, p: SocketAddr, cid: u32, ctx: Ctx, mut sd: Sd) {
    ctx.metrics.add(0, 1);
    ctx.metrics.add(1, 1);
    let mut up = ctx.upstream.clone();
    let hs = perform_handshake(MysqlStream::Plain(t), cid, &ctx, &mut up);
    let Ok(Ok((io, id, caps, db))) = tokio::time::timeout(Duration::from_secs(15), hs).await else {
        ctx.metrics.add(2, 1);
        ctx.metrics.sub(1, 1);
        return;
    };
    let c = &ctx.cfg;
    let vars = SessionVars {
        conn_id: cid,
        user_host: format!("{}@{}", id.0, p.ip()),
        ver: c.server_version.clone(),
        max_pkt: c.max_allowed_packet,
        database: db,
        idle: c.idle_timeout_secs,
        autocommit: true,
        ..Default::default()
    };
    let idle = Duration::from_secs(c.idle_timeout_secs.max(1));
    let max = c.max_allowed_packet;
    let mut st = ConnState {
        io,
        ctx: ctx.clone(),
        up,
        id,
        caps,
        multi: caps & CLIENT_MULTI_STATEMENTS != 0,
        vars,
        lsn: 0,
        global_ts: 0,
        sid: None,
        tx: None,
        next_stmt: 1,
        stmts: HashMap::new(),
    };
    if c.eager_sql_session
        && let Err(e) = st.ensure_session().await
    {
        tracing::warn!(cid, error = %e, "eager_sql_session failed");
    }
    loop {
        st.io.w.seq = 0;
        let pkt = tokio::select! {
            r = tokio::time::timeout(idle, st.io.read_packet(max)) => match r {
                Ok(Ok(p)) => p,
                Ok(Err(E::ConnectionClosed)) | Err(_) => break,
                Ok(Err(e)) => { let _ = st.io.send_err(&e).await; if e.is_fatal() { break; } continue; }
            },
            ch = sd.changed() => { if ch.is_err() || *sd.borrow() { break; } continue; }
        };
        let res = match pkt.split_first() {
            Some((&cmd, body)) => st.dispatch(cmd, body).await,
            None => Err(E::mysql(1047, "08S01", "empty command")),
        };
        match res {
            Ok(true) => {}
            Ok(false) | Err(E::ConnectionClosed | E::Io(_)) => break,
            Err(e) => {
                let _ = st.io.send_err(&e).await;
                if e.is_fatal() {
                    break;
                }
            }
        }
    }
    st.cleanup().await;
    ctx.metrics.sub(1, 1);
}

impl ConnState {
    fn qreq<'a>(&'a self, sql: &'a str, params: &'a [D], ro: bool, dur: Dur) -> QueryReq<'a> {
        QueryReq {
            database: &self.vars.database,
            session_id: self.sid,
            tx_id: self.tx.as_ref().map(|t| t.0.as_str()),
            min_lsn: self.lsn,
            min_global_ts: self.global_ts,
            durability: dur,
            read_pref: self.id.2.unwrap_or(self.ctx.cfg.read_preference),
            timeout_ms: self.vars.max_exec_ms(),
            sql,
            params,
            is_read_only: ro,
        }
    }
    fn observe(&mut self, m: RespMeta, body_lsn: u64) {
        if m.global_ts > 0 {
            self.global_ts = self.global_ts.max(m.global_ts);
        } else if !m.is_cat {
            self.lsn = self.lsn.max(m.local_lsn).max(body_lsn);
        }
    }
    fn flags(&self, more: bool) -> u16 {
        (u16::from(self.tx.is_some()) * SERVER_STATUS_IN_TRANS)
            | (u16::from(self.vars.autocommit) * SERVER_STATUS_AUTOCOMMIT)
            | (u16::from(more) * SERVER_MORE_RESULTS_EXISTS)
    }
    fn opts(&self, bin: bool, more: bool) -> WireOpts {
        WireOpts(self.caps, self.flags(false), bin, more)
    }
    fn push_ok(&mut self, more: bool, db: Option<&str>) {
        let f = self.flags(more);
        self.io.w.ok(self.caps, 0, 0, f, db);
    }
    fn rs(&mut self, cols: &[ColumnMeta], rows: &[Vec<D>], bin: bool, more: bool) -> Res<()> {
        self.vars.last_affected = -1;
        let o = self.opts(bin, more);
        self.io.w.datum_rs("", o, cols, rows)
    }
    async fn post(&self, p: &str, ex: &[(&'static str, &str)], b: Option<Value>) -> Res<Value> {
        self.up.rpc(Method::POST, p, ex, b).await
    }
    async fn post_meta(
        &self,
        p: &str,
        ex: &[(&'static str, &str)],
        b: Option<Value>,
    ) -> Res<(Value, RespMeta)> {
        self.up.rpc_meta(Method::POST, p, ex, b).await
    }
    async fn run_q(&mut self, sql: &str, params: &[D], ro: bool, dur: Dur) -> Res<UpRes> {
        match self.up.query(&self.qreq(sql, params, ro, dur)).await {
            Ok(r) => {
                self.observe(r.meta, r.lsn);
                Ok(r)
            }
            Err(e) => {
                let gone = matches!(&e, E::Mysql(1305, s, ..) if s == "25000")
                    || matches!(&e, E::Mysql(1205, s, m, _) if s == "40001" && m.to_ascii_lowercase().contains("transaction aborted"));
                if gone {
                    let _ = self.drop_tx();
                }
                Err(e)
            }
        }
    }
    fn drop_tx(&mut self) -> Option<String> {
        self.tx.take().map(|(id, _)| {
            self.ctx.metrics.active_transactions.fetch_sub(1, Relaxed);
            id
        })
    }
    async fn rollback_id(&self, id: &str) -> Res<()> {
        let b = Some(json!({"tx_id": id}));
        match self.post("/v1/tx/rollback", &[("x-tx-id", id)], b).await {
            Ok(_) | Err(E::Mysql(1305, ..)) => Ok(()),
            Err(e) => Err(e),
        }
    }
    async fn cleanup(&mut self) {
        if let Some(id) = self.drop_tx() {
            let _ = self.rollback_id(&id).await;
        }
        if let Some(s) = self.sid.take() {
            let p = format!("/v1/sessions/{s}");
            let _ = self.up.rpc(Method::DELETE, &p, &[], None).await;
        }
        let n = self.stmts.len() as u64;
        if n > 0 {
            self.stmts.clear();
            self.ctx.metrics.sub(7, n);
        }
    }
    async fn ensure_session(&mut self) -> Res<Uuid> {
        if let Some(s) = self.sid {
            return Ok(s);
        }
        let v = self
            .post("/v1/sessions", &[("x-db-durability", "sync")], None)
            .await?;
        let s = v["session_id"].as_str().and_then(|x| x.parse().ok());
        let s = s.ok_or_else(|| E::proto("sid"))?;
        self.sid = Some(s);
        Ok(s)
    }
    async fn begin_tx(&mut self, iso_ov: Option<Iso>, ro_ov: Option<bool>) -> Res<()> {
        if self.tx.is_some() {
            self.end_tx(true).await?;
        }
        let iso = iso_ov
            .or(self.vars.next_iso.take())
            .unwrap_or(self.vars.iso);
        let ro = ro_ov
            .or(self.vars.next_ro.take())
            .unwrap_or(self.vars.tx_ro || self.id.3);
        let (ls, gs) = (self.lsn.to_string(), self.global_ts.to_string());
        let mut ex = vec![("x-db-durability", dur_s(self.ctx.cfg.durability))];
        if !self.vars.database.is_empty()
            && self
                .vars
                .database
                .bytes()
                .all(|b| (0x20..=0x7E).contains(&b))
        {
            ex.push(("x-db-database", &self.vars.database));
        }
        if self.lsn > 0 {
            ex.push(("x-db-min-lsn", &ls));
        }
        if self.global_ts > 0 {
            ex.push(("x-db-min-global-ts", &gs));
        }
        let b = Some(json!({"isolation": iso, "read_only": ro}));
        let (v, meta) = self.post_meta("/v1/tx/begin", &ex, b).await?;
        let id = v["tx_id"].as_str().ok_or_else(|| E::proto("tx_id"))?;
        self.observe(meta, v["read_lsn"].as_u64().unwrap_or(0));
        self.tx = Some((id.into(), ro));
        self.ctx.metrics.active_transactions.fetch_add(1, Relaxed);
        Ok(())
    }
    async fn end_tx(&mut self, commit: bool) -> Res<()> {
        let Some(id) = self.drop_tx() else {
            return Ok(());
        };
        if !commit {
            return self.rollback_id(&id).await;
        }
        let (dur, ik) = (self.ctx.cfg.durability, Uuid::new_v4().to_string());
        let ex = [
            ("x-tx-id", &*id),
            ("x-db-durability", dur_s(dur)),
            ("idempotency-key", &ik),
        ];
        let b = Some(json!({"tx_id": id, "durability": dur}));
        match self.post_meta("/v1/tx/commit", &ex, b).await {
            Ok((v, meta)) => {
                self.observe(meta, v["commit_lsn"].as_u64().unwrap_or(0));
                Ok(())
            }
            Err(e) => {
                if !matches!(e, E::Mysql(1305 | 1180 | 2013, ..)) {
                    let _ = self.rollback_id(&id).await;
                }
                Err(e)
            }
        }
    }

    async fn dispatch(&mut self, cmd: u8, body: &[u8]) -> Res<bool> {
        let (caps, fl) = (self.caps, self.flags(false));
        match cmd {
            COM_QUIT => return Ok(false),
            COM_PING => {
                let up = self.up.health().await;
                ensure!(up, E::mysql(2013, "08S01", "upstream unreachable"));
                self.io.send_ok(caps, fl, None).await?;
            }
            COM_STATISTICS => {
                let s = self.ctx.metrics.render_mysql_statistics();
                self.io.w.frame(s.as_bytes());
                self.io.flush().await?;
            }
            COM_INIT_DB => {
                self.use_db(utf8(body)?.trim()).await?;
                let d = self.vars.database.clone();
                self.io.send_ok(caps, self.flags(false), Some(&d)).await?;
            }
            COM_QUERY => self.handle_query(utf8(body)?).await?,
            COM_FIELD_LIST => self.handle_field_list(body).await?,
            COM_STMT_PREPARE => self.handle_prepare(utf8(body)?).await?,
            COM_STMT_SEND_LONG_DATA => {
                ensure!(body.len() >= 6, E::proto("truncated LONG_DATA"));
                let (sid, pid) = (u32_le(body)?, u16::from_le_bytes([body[4], body[5]]));
                let max = self.ctx.cfg.max_allowed_packet;
                if let Some(st) = self.stmts.get_mut(&sid)
                    && usize::from(pid) < st.1
                {
                    let tot: usize = st.3.values().map(Vec::len).sum();
                    let ok = tot.saturating_add(body.len() - 6) <= max;
                    ensure!(ok, E::too_large(max));
                    st.3.entry(pid).or_default().extend_from_slice(&body[6..]);
                }
            }
            COM_STMT_EXECUTE => self.handle_execute(body).await?,
            COM_STMT_RESET => {
                let id = u32_le(body)?;
                let e = || E::mysql(1243, "HY000", format!("Unknown stmt ({id})"));
                self.stmts.get_mut(&id).ok_or_else(e)?.3.clear();
                self.io.send_ok(caps, fl, None).await?;
            }
            COM_STMT_CLOSE => {
                if let Ok(id) = u32_le(body)
                    && self.stmts.remove(&id).is_some()
                {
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
                self.cleanup().await;
                let db = self
                    .id
                    .1
                    .as_deref()
                    .unwrap_or(&self.ctx.cfg.default_database);
                self.vars.reset(db);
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
            .run_q(&sql, &[], false, self.ctx.cfg.durability)
            .await?;
        self.vars.database = r.new_database.unwrap_or_else(|| db.into());
        Ok(())
    }

    async fn handle_query(&mut self, raw_sql: &str) -> Res<()> {
        let (start, t) = (Instant::now(), raw_sql.trim());
        let res = async {
            ensure!(!t.is_empty(), E::mysql(1065, "42000", "Query was empty"));
            let semi = t.as_bytes().iter().position(|&b| b == b';');
            if semi.is_none() || semi == Some(t.len() - 1) {
                let s = t.strip_suffix(';').unwrap_or(t).trim();
                if s.is_empty() {
                    self.push_ok(false, None);
                } else {
                    self.exec_action(s, classify_statement(s)?, &[], false, false)
                        .await?;
                }
            } else {
                let stmts = split_sql_statements(raw_sql);
                ensure!(stmts.len() <= 1 || self.multi, E::syntax("multi-stmt off"));
                if stmts.is_empty() {
                    self.push_ok(false, None);
                } else {
                    self.exec_multi(&stmts).await?;
                }
            }
            self.io.flush().await
        }
        .await;
        let us = start.elapsed().as_micros() as u64;
        self.ctx.metrics.record_query(false, res.is_ok(), us);
        res
    }

    async fn exec_multi(&mut self, stmts: &[&str]) -> Res<()> {
        let mut acts = Vec::with_capacity(stmts.len());
        for s in stmts {
            acts.push(classify_statement(s)?);
        }
        let mut i = 0;
        while i < stmts.len() {
            if self.tx.is_none()
                && acts[i] == A::TxBegin
                && let Some(end) = find_tx_batch_end(&acts, i)
            {
                let (iso_ov, ro_ov) = parse_tx_begin(stmts[i])?;
                let ro = ro_ov
                    .or(self.vars.next_ro)
                    .unwrap_or(self.vars.tx_ro || self.id.3);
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
                self.exec_action(stmts[i], acts[i], &[], false, i + 1 < stmts.len())
                    .await?;
                i += 1;
            }
        }
        Ok(())
    }

    async fn run_tx_batch(&mut self, sqls: &[&str], iso: Iso, more: bool) -> Res<()> {
        let req = self.qreq("", &[], false, self.ctx.cfg.durability);
        let res = self.up.tx_batch(&req, iso, sqls).await?;
        let st =
            SERVER_STATUS_IN_TRANS | (u16::from(self.vars.autocommit) * SERVER_STATUS_AUTOCOMMIT);
        let o = WireOpts(self.caps, st, false, true);
        self.io.w.ok(o.0, 0, 0, o.eff(), None);
        self.apply_res(&res, o)?;
        self.vars.last_affected = 0;
        self.push_ok(more, None);
        Ok(())
    }

    async fn exec_part(&mut self, part: &[&str], acts: &[A], ro: bool, d: Dur, m: bool) -> Res<()> {
        let is_gtx = self.tx.as_ref().is_some_and(|t| t.0.starts_with("gtx:"));
        if !is_gtx {
            let o = self.opts(false, m);
            match self.exec_up(&part.join("\n;\n"), &[], ro, d, o).await {
                Ok(()) => return Ok(()),
                Err(E::Mysql(1235, _, ref msg, _))
                    if part.len() > 1 && msg.contains("one SQL statement per request") => {}
                Err(e) => return Err(e),
            }
        }
        for (idx, (&s, &a)) in part.iter().zip(acts).enumerate() {
            let s_ro = matches!(a, A::Upstream { f } if f & UP_RO != 0);
            let o = self.opts(false, m || idx + 1 < part.len());
            self.exec_up(s, &[], s_ro, d, o).await?;
        }
        Ok(())
    }

    async fn exec_batch(&mut self, sqls: &[&str], acts: &[A], more: bool) -> Res<()> {
        let dur = self.ctx.cfg.durability;
        let need = acts
            .iter()
            .any(|a| matches!(a, A::Upstream { f } if f & UP_TX != 0));
        if !self.vars.autocommit && self.tx.is_none() && need {
            self.begin_tx(None, None).await?;
        }
        let all_ro = acts
            .iter()
            .all(|a| matches!(a, A::Upstream { f } if f & UP_RO != 0));
        if self.tx.is_some() || all_ro {
            return self.exec_part(sqls, acts, all_ro, dur, more).await;
        }
        let is_w = |a: &A| matches!(a, A::Upstream { f } if f & UP_RO == 0);
        let lw = acts.iter().rposition(is_w).unwrap_or(0);
        for (part, pact, ro, d, m) in [
            (&sqls[..lw], &acts[..lw], false, Dur::Async, true),
            (
                &sqls[lw..=lw],
                &acts[lw..=lw],
                false,
                dur,
                more || lw + 1 < sqls.len(),
            ),
            (&sqls[lw + 1..], &acts[lw + 1..], true, dur, more),
        ] {
            if !part.is_empty() {
                self.exec_part(part, pact, ro, d, m).await?;
            }
        }
        Ok(())
    }

    fn apply_res(&mut self, res: &UpRes, o: WireOpts) -> Res<()> {
        let (lsn, lid, ndb, aff) = self.io.w.upstream_res(&self.vars.database, o, res)?;
        self.observe(res.meta, lsn);
        if let Some(d) = ndb {
            self.vars.database = d;
        }
        if let Some(l) = lid {
            self.vars.last_insert_id = l;
        }
        self.vars.last_affected = aff;
        Ok(())
    }

    async fn exec_up(&mut self, sql: &str, ps: &[D], ro: bool, d: Dur, o: WireOpts) -> Res<()> {
        let r = self.run_q(sql, ps, ro, d).await?;
        self.apply_res(&r, o)
    }

    async fn exec_action(&mut self, sql: &str, act: A, ps: &[D], bin: bool, more: bool) -> Res<()> {
        let (dur, mut ok_db) = (self.ctx.cfg.durability, None::<Option<String>>);
        match act {
            A::Empty => self.push_ok(more, None),
            A::TxBegin => {
                let (iso, ro) = parse_tx_begin(sql)?;
                self.begin_tx(iso, ro).await?;
                ok_db = Some(None);
            }
            A::TxEnd(commit, chain) => {
                let ro = self.tx.as_ref().map(|t| t.1);
                self.end_tx(commit).await?;
                if chain {
                    self.begin_tx(None, ro).await?;
                }
                ok_db = Some(None);
            }
            A::UseDb => {
                self.use_db(&parse_use(sql)?).await?;
                ok_db = Some(Some(self.vars.database.clone()));
            }
            A::Set => {
                let (staged, commit, sql_mode) = self.vars.stage_set(sql, ps)?;
                if let Some(mode) = sql_mode {
                    self.ensure_session().await?;
                    let ssql = format!("SET sql_mode = '{}'", mode.replace('\'', "''"));
                    let mut req = self.qreq(&ssql, &[], false, dur);
                    (req.tx_id, req.read_pref) = (None, ReadPreference::Primary);
                    self.up.query(&req).await?;
                }
                if commit && self.tx.is_some() {
                    self.end_tx(true).await?;
                }
                self.vars = staged;
                ok_db = Some(None);
            }
            A::LocalSelect => match self.vars.eval_local_select(sql, ps)? {
                Some((m, rows)) => {
                    self.vars.last_affected = -1;
                    self.rs(&m, &rows, bin, more)?;
                }
                None => {
                    let o = self.opts(bin, more);
                    self.exec_up(sql, ps, true, dur, o).await?;
                }
            },
            A::ShowWarnings => {
                let cols: Vec<_> = "Level:VARCHAR|Code:INT UNSIGNED|Message:VARCHAR"
                    .split('|')
                    .map(|p| {
                        let (n, t) = p.split_once(':').unwrap();
                        ColumnMeta {
                            name: n.into(),
                            data_type: t.into(),
                        }
                    })
                    .collect();
                self.rs(&cols, &[], bin, more)?;
            }
            A::ShowCount(err) => {
                let n = if err {
                    "@@session.error_count"
                } else {
                    "@@session.warning_count"
                };
                let c = [ColumnMeta {
                    name: n.into(),
                    data_type: "".into(),
                }];
                self.rs(&c, &[vec![D::UInt64(0)]], bin, more)?;
            }
            A::ShowVars(has_where) => {
                let like = parse_show_vars_like(sql, ps);
                let sub = (!ps.is_empty())
                    .then(|| {
                        like.as_ref()
                            .map(|p| format!("SHOW VARIABLES LIKE '{}'", p.replace('\'', "''")))
                    })
                    .flatten();
                let mut res = self
                    .run_q(sub.as_deref().unwrap_or(sql), &[], true, dur)
                    .await?;
                self.vars
                    .overlay_show_variables(&mut res.rows, like.as_deref(), has_where);
                self.rs(&res.columns, &res.rows, bin, more)?;
            }
            A::Upstream { f } => {
                if f & UP_SESS != 0 {
                    self.ensure_session().await?;
                }
                let need = !self.vars.autocommit && self.tx.is_none() && f & UP_TX != 0;
                if f & UP_COMMIT != 0 && self.tx.is_some() {
                    self.end_tx(true).await?;
                } else if need && f & (UP_SESS | UP_DDL) == 0 {
                    self.begin_tx(None, None).await?;
                }
                let o = self.opts(bin, more);
                self.exec_up(sql, ps, f & UP_RO != 0, dur, o).await?;
            }
        }
        if let Some(db) = ok_db {
            self.vars.last_affected = 0;
            self.push_ok(more, db.as_deref());
        }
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
        let res = self.run_q(&sql, &[], true, self.ctx.cfg.durability).await?;
        let (f, schema) = (self.flags(false), self.vars.database.clone());
        for row in &res.rows {
            let cn = row.first().and_then(D::as_str).unwrap_or("");
            if !sql_like_ci(cn, pat) {
                continue;
            }
            let ct = row.get(1).and_then(D::as_str).unwrap_or("VARCHAR");
            let def = row
                .get(5)
                .filter(|d| !d.is_null())
                .and_then(D::to_string_lossy);
            let ty = col_ty_from_simpledb(ct, &[], 0);
            self.io.w.col((&schema, tbl, cn), ty, Some(def.as_deref()));
        }
        self.io.w.rowset_eof(self.caps, f);
        self.io.flush().await
    }

    async fn handle_prepare(&mut self, sql: &str) -> Res<()> {
        let ok = self.stmts.len() < self.ctx.cfg.max_prepared_stmts_per_conn;
        ensure!(ok, E::mysql(1461, "42000", "max_prepared_stmt_count"));
        let stmts = split_sql_statements(sql);
        ensure!(stmts.len() == 1, E::syntax("PREPARE expects 1 stmt"));
        let single = stmts[0].to_string();
        let (plan, np) = (validate_prepared_sql(&single)?, count_placeholders(&single));
        let ok = np <= u16::MAX as usize;
        ensure!(ok, E::mysql(1390, "HY000", "too many ?"));
        let mut id = self.next_stmt.max(1);
        while self.stmts.contains_key(&id) {
            id = id.wrapping_add(1).max(1);
        }
        self.next_stmt = id.wrapping_add(1).max(1);
        let ps = PreparedStmt(Arc::new((single, plan)), np, vec![], HashMap::new());
        self.stmts.insert(id, ps);
        self.ctx.metrics.add(7, 1);
        let (i, p) = (id.to_le_bytes(), (np as u16).to_le_bytes());
        let f = [0, i[0], i[1], i[2], i[3], 0, 0, p[0], p[1], 0, 0, 0];
        self.io.w.frame(&f);
        if np > 0 {
            let (ty, f) = ((MYSQL_TYPE_VAR_STRING, 0, 1020, 0), self.flags(false));
            for _ in 0..np {
                self.io.w.col(("", "", "?"), ty, None);
            }
            self.io.w.eof_if(self.caps, f);
        }
        self.io.flush().await
    }

    async fn handle_execute(&mut self, body: &[u8]) -> Res<()> {
        let start = Instant::now();
        let res = async {
            ensure!(body.len() >= 9, E::proto("truncated EXECUTE"));
            let id = u32_le(body)?;
            let e = || E::mysql(1243, "HY000", format!("Unknown stmt ({id})"));
            let st = self.stmts.get_mut(&id).ok_or_else(e)?;
            let (compiled, long) = (Arc::clone(&st.0), std::mem::take(&mut st.3));
            let params = decode_binary_params(body, &mut 9, st.1, &mut st.2, &long)?;
            self.exec_action(&compiled.0, compiled.1, &params, true, false)
                .await?;
            self.io.flush().await
        }
        .await;
        let us = start.elapsed().as_micros() as u64;
        self.ctx.metrics.record_query(true, res.is_ok(), us);
        res
    }
}

fn is_batchable(a: A) -> bool {
    matches!(a, A::Upstream { f } if f != 0 && f & (UP_DDL | UP_COMMIT | UP_SESS) == 0)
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
