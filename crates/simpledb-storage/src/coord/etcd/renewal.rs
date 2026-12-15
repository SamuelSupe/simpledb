use super::*;

const ATTEMPT: Duration = ms(350);
const RECONNECT: Duration = ms(50);
type KeeperStream = (etcd_client::LeaseKeeper, etcd_client::LeaseKeepAliveStream);
def_fns! {
    async fn keepalive(mut cli: Client, lid: i64, mut stream: Option<KeeperStream>) -> Option<(KeeperStream, Instant, i64, bool)> {
        let sent = Instant::now();
        if let Some((tx, rx)) = stream.as_mut() {
            tx.keep_alive().await.ok()?;
            let r = rx.message().await.ok()??;
            return (r.id() == lid).then(|| (stream.unwrap(), sent, r.ttl(), false));
        }
        let fresh = cli.lease_keep_alive(lid).await.ok()?;
        (fresh.0.id() == lid).then_some((fresh, sent, 1, true))
    }
}
async fn renew_transaction<T, F: std::future::Future<Output = Result<T, etcd_client::Error>>>(
    mut send: impl FnMut() -> F,
) -> R<T> {
    let first = send();
    tokio::pin!(first);
    let mut pend = match tokio::time::timeout(ATTEMPT, &mut first).await {
        Ok(Ok(r)) => return Ok(r),
        Ok(Err(_)) => false,
        Err(_) => true,
    };
    for attempt in 1..=4 {
        let retry = async {
            tokio::time::sleep(RECONNECT).await;
            tokio::time::timeout(ATTEMPT, send()).await
        };
        tokio::pin!(retry);
        let res = tokio::select! { biased;
            r = &mut first, if pend => match r {
                Ok(v) => return Ok(v),
                Err(_) => { pend = false; retry.await }
            },
            r = &mut retry => r,
        };
        match res {
            Ok(Ok(v)) => return Ok(v),
            Ok(Err(e)) if attempt == 4 => return Err(map_err("txn renew_lease", e)),
            _ => (),
        }
    }
    Err(sto("etcd renewal timeout"))
}
impl EtcdLeaseBackend {
    def_fns! {
    pub(super) async fn start_keeper(&self, lid: i64, ttl_ms: u64, granted: Instant) -> R<()> {
        let mut cli = self.client.clone();
        let st = cli.lease_keep_alive(lid).await.map_err(|e| map_err("lease_keep_alive", e))?;
        bail_if!(st.0.id() != lid, sto("unexpected keepalive lease ID"));
        let (mut stream, ttl) = (Some(st), ms(ttl_ms.max(2_000)));
        let iv = self.cfg.keep_alive_interval_ms.min((ttl_ms / 10).max(200)).max(100);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let deadline = Arc::new(LeaseDeadline::new(granted + ttl.mul_f64(0.8)));
        let dl = deadline.clone();
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(ms(iv));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    r = stop_rx.changed() => { ret_if!(r.is_err() || *stop_rx.borrow(), ()); continue; }
                    _ = tk.tick() => {}
                }
                let rem = dl.get().saturating_duration_since(Instant::now());
                brk_if!(rem.is_zero());
                let primary = keepalive(cli.clone(), lid, stream.take());
                let reconnect = async {
                    tokio::time::sleep(ATTEMPT).await;
                    loop {
                        let ka = keepalive(cli.clone(), lid, None);
                        when!(let Ok(Some(r)) = tokio::time::timeout(ATTEMPT, ka).await => return Some(r));
                        tokio::time::sleep(RECONNECT).await;
                    }
                };
                let reply = tokio::select! { biased;
                    _ = tokio::time::sleep(rem) => None,
                    r = primary => r,
                    r = reconnect => r,
                };
                brk_if!(Instant::now() >= dl.get());
                match reply {
                    Some((act, sent, secs, fresh)) if secs > 0 => {
                        let next = sent + ttl.min(Duration::from_secs(secs as u64)).mul_f64(0.8);
                        brk_if!(!dl.refresh(next, fresh));
                        stream = Some(act);
                        when!(fresh => tk.reset_after(RECONNECT));
                    }
                    Some(_) => break,
                    None => tk.reset_after(RECONNECT),
                }
            }
            dl.expire();
        });
        self.keepers.lock().insert(lid, ActiveKeeper(deadline, stop_tx));
        Ok(())
    }
    pub(super) async fn renew_if_held(&self, lid: i64, prev: &Lr, next: &Lr) -> R<bool> {
        let (ck, tk, lk) = (self.keys.claim(), self.keys.term(), self.keys.leader());
        let (tv, prior, val, mut missing) = (next.term.to_string(), enc_vec(prev)?, enc_vec(next)?, false);
        loop {
            let guard = pick!(missing => cmp_absent(lk.as_str()) ; cmp_eq(lk.as_str(), prior.clone()));
            let txn = Txn::new().when([cmp_lease(ck.as_str(), lid), cmp_eq(tk.as_str(), tv.as_str()), guard])
                .and_then([put_lease(lk.as_str(), val.clone(), lid)])
                .or_else([get_op(ck.as_str()), get_op(tk.as_str()), get_op(lk.as_str())]);
            let resp = renew_transaction(|| {
                let (mut c, t) = (self.client.clone(), txn.clone());
                async move { c.txn(t).await }
            }).await?;
            ret_if!(resp.succeeded(), Ok(true));
            let ops = resp.op_responses();
            let [TGet(own), TGet(cur), TGet(pubd)] = ops.as_slice() else {
                return Err(sto("incomplete lease renewal result"));
            };
            let held = own.kvs().first().is_some_and(|k| k.lease() == lid)
                && cur.kvs().first().is_some_and(|k| k.value() == tv.as_bytes());
            ret_if!(!held, Ok(false));
            when!(let Some(kv) = pubd.kvs().first() => return Ok(kv.lease() == lid && kv.value() == val));
            ret_if!(missing || prev.lease_seq != 1, Ok(false));
            missing = true;
        }
    }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn renewal_accepts_the_original_reply_while_a_retry_is_stalled() {
        let (rel, mut orig) = (tokio::sync::Notify::new(), true);
        let res = renew_transaction(|| {
            let (f, s) = (std::mem::take(&mut orig), &rel);
            async move {
                if f {
                    s.notified().await;
                    Ok(())
                } else {
                    s.notify_one();
                    std::future::pending().await
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(4), res)
            .await
            .unwrap()
            .unwrap();
    }
}
