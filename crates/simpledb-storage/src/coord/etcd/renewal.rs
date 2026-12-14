use super::*;
const ATTEMPT: Duration = Duration::from_millis(350);
const RECONNECT: Duration = Duration::from_millis(50);
type KeeperStream = (etcd_client::LeaseKeeper, etcd_client::LeaseKeepAliveStream);
async fn keepalive(
    mut cli: Client,
    lid: i64,
    mut stream: Option<KeeperStream>,
) -> Option<(KeeperStream, Instant, i64, bool)> {
    let sent = Instant::now();
    if let Some((tx, rx)) = stream.as_mut() {
        tx.keep_alive().await.ok()?;
        let r = rx.message().await.ok()??;
        return (r.id() == lid).then(|| (stream.unwrap(), sent, r.ttl(), false));
    }
    let fresh = cli.lease_keep_alive(lid).await.ok()?;
    (fresh.0.id() == lid).then_some((fresh, sent, 1, true))
}
async fn renew_transaction<T, F: std::future::Future<Output = Result<T, etcd_client::Error>>>(
    mut send: impl FnMut() -> F,
) -> DbResult<T> {
    let first = send();
    tokio::pin!(first);
    let mut pending = match tokio::time::timeout(ATTEMPT, &mut first).await {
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
        r = &mut first, if pending => match r { Ok(reply) => return Ok(reply), Err(_) => { pending = false; retry.await } },
        r = &mut retry => r };
        match res {
            Ok(Ok(reply)) => return Ok(reply),
            Ok(Err(e)) if attempt == 4 => return Err(map_etcd_err("txn renew_lease", e)),
            _ => (),
        }
    }
    Err(DbError::Storage("etcd renewal timeout".into()))
}
impl EtcdLeaseBackend {
    pub(super) async fn start_keeper(
        &self,
        lid: i64,
        ttl_ms: u64,
        granted_at: Instant,
    ) -> DbResult<()> {
        let mut cli = self.client.clone();
        let mut stream = Some(
            cli.lease_keep_alive(lid)
                .await
                .map_err(|e| map_etcd_err("lease_keep_alive", e))?,
        );
        if !stream.as_ref().is_some_and(|(k, _)| k.id() == lid) {
            return Err(DbError::Storage(
                "unexpected etcd keepalive lease ID".into(),
            ));
        }
        let (ttl, interval_ms) = (
            Duration::from_millis(ttl_ms.max(2_000)),
            self.cfg
                .keep_alive_interval_ms
                .min((ttl_ms / 10).max(200))
                .max(100),
        );
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let keeper = ActiveKeeper {
            deadline: Arc::new(LeaseDeadline::new(granted_at + ttl.mul_f64(0.8))),
            stop_tx,
        };
        let deadline = keeper.deadline.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { r = stop_rx.changed() => if r.is_err() || *stop_rx.borrow() { return; } else { continue; }, _ = ticker.tick() => {} }
                let rem = deadline.get().saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                let primary = keepalive(cli.clone(), lid, stream.take());
                let reconnect = async {
                    tokio::time::sleep(ATTEMPT).await;
                    loop {
                        if let Ok(Some(r)) =
                            tokio::time::timeout(ATTEMPT, keepalive(cli.clone(), lid, None)).await
                        {
                            return Some(r);
                        }
                        tokio::time::sleep(RECONNECT).await;
                    }
                };
                let reply = tokio::select! { biased; _ = tokio::time::sleep(rem) => None, r = primary => r, r = reconnect => r };
                if Instant::now() >= deadline.get() {
                    break;
                }
                match reply {
                    Some((active, sent, secs, fresh)) if secs > 0 => {
                        if !deadline.refresh(
                            sent + ttl.min(Duration::from_secs(secs as u64)).mul_f64(0.8),
                            fresh,
                        ) {
                            break;
                        }
                        stream = Some(active);
                        if fresh {
                            ticker.reset_after(RECONNECT);
                        }
                    }
                    Some(_) => break,
                    None => ticker.reset_after(RECONNECT),
                }
            }
            deadline.expire();
        });
        self.keepers.lock().insert(lid, keeper);
        Ok(())
    }
    pub(super) async fn renew_if_held(
        &self,
        lid: i64,
        prev: &LeaseRecord,
        next: &LeaseRecord,
    ) -> DbResult<bool> {
        let (claim, term, leader, tv, prior, value) = (
            self.keys.ha_leader_claim(),
            self.keys.ha_term(),
            self.keys.ha_leader(),
            next.term.to_string(),
            enc_json(prev)?.to_vec(),
            enc_json(next)?.to_vec(),
        );
        let mut missing = false;
        loop {
            let guard = if missing {
                Compare::create_revision(leader.as_str(), CompareOp::Equal, 0)
            } else {
                Compare::value(leader.as_str(), CompareOp::Equal, prior.clone())
            };
            let txn = Txn::new()
                .when([
                    Compare::lease(claim.as_str(), CompareOp::Equal, lid),
                    Compare::value(term.as_str(), CompareOp::Equal, tv.as_str()),
                    guard,
                ])
                .and_then([TxnOp::put(
                    leader.as_str(),
                    value.clone(),
                    Some(PutOptions::new().with_lease(lid)),
                )])
                .or_else([
                    TxnOp::get(claim.as_str(), None),
                    TxnOp::get(term.as_str(), None),
                    TxnOp::get(leader.as_str(), None),
                ]);
            let resp = renew_transaction(|| {
                let (mut c, t) = (self.client.clone(), txn.clone());
                async move { c.txn(t).await }
            })
            .await?;
            if resp.succeeded() {
                return Ok(true);
            }
            let ops = resp.op_responses();
            let [
                TxnOpResponse::Get(owner),
                TxnOpResponse::Get(cur),
                TxnOpResponse::Get(pubd),
            ] = ops.as_slice()
            else {
                return Err(DbError::Storage("incomplete lease renewal result".into()));
            };
            if !owner.kvs().first().is_some_and(|k| k.lease() == lid)
                || !cur
                    .kvs()
                    .first()
                    .is_some_and(|k| k.value() == tv.as_bytes())
            {
                return Ok(false);
            }
            if let Some(kv) = pubd.kvs().first() {
                return Ok(kv.lease() == lid && kv.value() == value);
            }
            if missing || prev.lease_seq != 1 {
                return Ok(false);
            }
            missing = true;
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
