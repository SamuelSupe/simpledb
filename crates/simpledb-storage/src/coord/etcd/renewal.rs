use super::*;
use simpledb_common::etcd::Member;
use std::future::Future;

type KeeperStream = (etcd_client::LeaseKeeper, etcd_client::LeaseKeepAliveStream);

fn same_member(member: &Member, header: Option<&etcd_client::ResponseHeader>) -> bool {
    member.cluster == 0 || header.is_some_and(|h| h.cluster_id() == member.cluster && h.member_id() == member.id)
}

// Only used for one lease ID or one immutable conditional transaction. A
// transport error cannot cancel the other attempt. A negative authoritative
// response (zero TTL / CAS miss) is a response, not a transport error.
async fn race_renewal<T>(
    first: impl Future<Output = R<T>>,
    second: impl Future<Output = R<T>>,
    deadline: Instant,
) -> R<T> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() { return Err(sto("expired lease renewal")); }
    let race = async {
        tokio::pin!(first, second);
        tokio::select! {
            biased;
            r = &mut first => return match r { Ok(v) => Ok(v), Err(e) => second.await.or(Err(e)) },
            _ = tokio::time::sleep(ms(100).min(remaining / 4)) => {}
        }
        tokio::select! {
            biased;
            r = &mut first => match r { Ok(v) => Ok(v), Err(e) => second.await.or(Err(e)) },
            r = &mut second => match r { Ok(v) => Ok(v), Err(_) => first.await },
        }
    };
    tokio::time::timeout_at(deadline.into(), race).await.map_err(|_| sto("LS renewal budget exhausted"))?
}

async fn keepalive(mut member: Member, lid: i64, stream: Option<KeeperStream>) -> R<(Member, KeeperStream, Instant, i64)> {
    let sent = Instant::now();
    let (mut tx, mut rx) = match stream {
        Some(pair) => pair,
        // The etcd client consumes the first response. Ask for another one
        // on the same stream to obtain an actual TTL and member identity.
        None => member.client.lease_keep_alive(lid).await.map_err(|e| map_err("keeper reconnect", e))?,
    };
    bail_if!(tx.id() != lid, sto("unexpected keepalive lease ID"));
    tx.keep_alive().await.map_err(|e| map_err("keepalive send", e))?;
    let r = rx.message().await.map_err(|e| map_err("keepalive reply", e))?.ok_or_else(|| sto("keeper EOF"))?;
    bail_if!(r.id() != lid || !same_member(&member, r.header()), sto("unverified keepalive reply"));
    Ok((member, (tx, rx), sent, r.ttl()))
}

impl EtcdLeaseBackend {
    def_fns! {
    pub(super) async fn start_keeper(&self, lid: i64, ttl_ms: u64, granted: Instant, member_id: i64) -> R<()> {
        let clients = self.client.clone();
        let mut owner = clients.lease_member();
        let st = owner.client.lease_keep_alive(lid).await.map_err(|e| map_err("lease_keep_alive", e))?;
        bail_if!(st.0.id() != lid, sto("unexpected keepalive lease ID"));
        let (mut stream, ttl) = (Some(st), ms(ttl_ms.max(1_000)));
        let iv = self.cfg.keep_alive_interval_ms.min((ttl_ms / 10).max(200)).max(100);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let deadline = Arc::new(LeaseDeadline::new(granted + ttl.mul_f64(0.8)));
        let dl = deadline.clone();
        let ls = self.cfg.cell_id.clone();
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(ms(iv));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                let tick = tokio::select! { biased; _ = stop_rx.changed() => break, t = tk.tick() => t };
                let wake_ms = tick.elapsed().as_millis() as u64;
                let (started, until) = (Instant::now(), dl.get());
                if started >= until { break; }
                if stream.is_none() { owner = clients.lease_member(); }
                let id = owner.id;
                let alternate = async {
                    let (m, _permit) = clients.ready_alternate(id, until).await.ok_or_else(|| sto("no alternate keeper endpoint"))?;
                    bail_if!(Instant::now() >= dl.get(), sto("expired keeper"));
                    tracing::info!(%ls, lid, primary=id, alternate=m.id, "HA alternate keeper");
                    keepalive(m, lid, None).await
                };
                let reply = tokio::select! {
                    biased;
                    _ = stop_rx.changed() => break,
                    r = race_renewal(keepalive(owner.clone(), lid, stream.take()), alternate, until) => r,
                };
                if wake_ms >= 25 || started.elapsed() >= ms(50) {
                    tracing::info!(%ls, lid, primary=id, wake_ms, elapsed_ms=started.elapsed().as_millis() as u64,
                        budget_ms=until.saturating_duration_since(started).as_millis() as u64, "HA keeper latency");
                }
                if Instant::now() >= until { break; }
                match reply {
                    Ok((member, pair, sent, secs)) if secs > 0 => {
                        let next = sent + ttl.min(Duration::from_secs(secs as u64)).mul_f64(0.8);
                        if !dl.refresh(next, false) { break; }
                        owner = member;
                        stream = Some(pair);
                    }
                    Ok(_) => break,
                    Err(_) => tk.reset_after(ms(50)),
                }
            }
            dl.expire();
        });
        self.keepers.lock().insert(lid, ActiveKeeper(deadline, stop_tx, member_id));
        Ok(())
    }
    pub(super) async fn renew_if_held(&self, lid: i64, prev: &Lr, next: &Lr, member_id: i64, deadline: Instant) -> R<bool> {
        let (ck, tk, lk) = (self.keys.claim(), self.keys.term(), self.keys.leader());
        let (tv, prior, val, mut missing) = (next.term.to_string(), enc_vec(prev)?, enc_vec(next)?, false); loop {
            let guard = pick!(missing => cmp_absent(lk.as_str()) ; cmp_eq(lk.as_str(), prior.clone()));
            let mut cmps = vec![cmp_lease(ck.as_str(), lid), cmp_eq(tk.as_str(), tv.as_str()), guard];
            managed::session_guards(&self.cfg, member_id, &mut cmps);
            let mut verify = vec![get_op(ck.as_str()), get_op(tk.as_str()), get_op(lk.as_str())];
            if !missing { cmps.push(cmp_lease(lk.as_str(), lid)); }
            if let Some(s) = &self.cfg.managed {
                verify.push(get_op(managed::key(&self.cfg, "storage")));
                verify.push(get_op(managed::key(&self.cfg, &format!("nodes/{}", s.node_id))));
            }
            let txn = Txn::new().when(cmps).and_then([put_lease(lk.as_str(), val.clone(), lid)]).or_else(verify);
            ret_if!(Instant::now() >= deadline, Ok(false));
            let first = self.client.lease_member();
            let id = first.id;
            let started = Instant::now();
            let send = |mut m: Member| {
                let txn = txn.clone();
                async move {
                    let r = m.client.txn(txn).await.map_err(|e| map_err("txn renew_lease", e))?;
                    bail_if!(!same_member(&m, r.header()), sto("unverified renewal response"));
                    Ok(r)
                }
            };
            let retry = async {
                let (other, _permit) = self.client.ready_alternate(id, deadline).await.ok_or_else(|| sto("no alternate lease endpoint"))?;
                let live = self.keepers.lock().get(&lid).is_some_and(|k| k.2 == member_id && Instant::now() < k.0.get());
                bail_if!(!live || Instant::now() >= deadline, sto("expired renewal"));
                tracing::info!(ls=%self.cfg.cell_id, lid, primary=id, alternate=other.id, seq=next.lease_seq, "HA alternate CAS");
                send(other).await
            };
            let reply = race_renewal(send(first), retry, deadline).await;
            if started.elapsed() >= ms(50) {
                tracing::info!(ls=%self.cfg.cell_id, lid, primary=id, elapsed_ms=started.elapsed().as_millis() as u64, seq=next.lease_seq, "HA CAS latency");
            }
            let resp = reply?;
            ret_if!(Instant::now() >= deadline, Ok(false));
            ret_if!(resp.succeeded(), Ok(true)); let ops = resp.op_responses();
            let [TGet(own), TGet(cur), TGet(pubd), rest @ ..] = ops.as_slice() else { return Err(sto("incomplete lease renewal result")); };
            // A lost reply can leave the exact next record in etcd, even if
            // the process lease or storage binding changed before the retry.
            if let Some(s) = &self.cfg.managed {
                let [TGet(binding), TGet(node)] = rest else { return Err(sto("missing session verification")); };
                if !binding.kvs().first().is_some_and(|kv| kv.mod_revision() == s.binding_revision)
                    || !node.kvs().first().is_some_and(|kv| kv.lease() == member_id) {
                    return Ok(false);
                }
            }
            let held = own.kvs().first().is_some_and(|k| k.lease() == lid) && cur.kvs().first().is_some_and(|k| k.value() == tv.as_bytes());
            ret_if!(!held, Ok(false)); when!(let Some(kv) = pubd.kvs().first() => return Ok(kv.lease() == lid && kv.value() == val));
            ret_if!(missing || prev.lease_seq != 1, Ok(false)); missing = true;
        }
    }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn original_reply_can_win_while_an_alternate_is_stalled() {
        let release = tokio::sync::Notify::new();
        let first = async { release.notified().await; Ok(()) };
        let second = async { release.notify_one(); std::future::pending().await };
        race_renewal(first, second, Instant::now() + ms(2_000)).await.unwrap();
    }
    #[tokio::test]
    async fn transport_errors_and_negative_proofs_have_different_semantics() {
        let deadline = Instant::now() + ms(2_000);
        let v = race_renewal(async { Err(sto("transport")) }, async { Ok(7) }, deadline).await.unwrap();
        assert_eq!(v, 7);
        let negative = race_renewal(async { Ok(false) }, async { panic!("retried a definitive rejection") }, deadline).await.unwrap();
        assert!(!negative);
        let second = race_renewal(std::future::pending(), async { Ok(5) }, deadline).await.unwrap();
        assert_eq!(second, 5);
        let expired = race_renewal(async { Ok(1) }, async { Ok(2) }, Instant::now()).await;
        assert!(expired.is_err());
    }
}
