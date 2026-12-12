use super::*;

// A gRPC stream may stay attached to a dead voter. Race a slow stream
// against a new connection without discarding an in-flight valid response.
const ATTEMPT: Duration = Duration::from_millis(350);
const RECONNECT: Duration = Duration::from_millis(50);

type KeeperStream = (etcd_client::LeaseKeeper, etcd_client::LeaseKeepAliveStream);

async fn keepalive(
    mut client: Client,
    lease_id: i64,
    mut stream: Option<KeeperStream>,
) -> Option<(KeeperStream, Instant, i64, bool)> {
    let sent = Instant::now();
    if let Some((sender, receiver)) = stream.as_mut() {
        sender.keep_alive().await.ok()?;
        let response = receiver.message().await.ok()??;
        if response.id() != lease_id {
            return None;
        }
        return Some((stream?, sent, response.ttl(), false));
    }
    // etcd-client consumes the first positive reply when opening a stream.
    // It exposes the ID but not its integer TTL. Credit only the proven
    // lower bound of one second and promptly ask for the exact TTL.
    let fresh = client.lease_keep_alive(lease_id).await.ok()?;
    if fresh.0.id() != lease_id {
        return None;
    }
    Some((fresh, sent, 1, true))
}

// A delayed response can still establish ownership before the local fence.
// Keep the first request alive while trying the same conditional operation
// through the endpoint pool. The HA loop can cancel both at its earlier
// deadline and credits the original send time, never the retry time.
async fn renew_transaction<T, F>(mut send: impl FnMut() -> F) -> DbResult<T>
where
    F: std::future::Future<Output = Result<T, etcd_client::Error>>,
{
    let first = send();
    tokio::pin!(first);
    let mut pending = match tokio::time::timeout(ATTEMPT, &mut first).await {
        Ok(Ok(reply)) => return Ok(reply),
        Ok(Err(_)) => false,
        Err(_) => true,
    };
    for attempt in 1..=4 {
        tracing::debug!(target: "simpledb_lease_timing", attempt, "lease_retry");
        let retry = async {
            tokio::time::sleep(RECONNECT).await;
            tokio::time::timeout(ATTEMPT, send()).await
        };
        tokio::pin!(retry);
        let result = tokio::select! {
            biased;
            result = &mut first, if pending => match result {
                Ok(reply) => {
                    tracing::debug!(target: "simpledb_lease_timing", attempt, "lease_original_reply");
                    return Ok(reply);
                }
                Err(_) => {
                    pending = false;
                    retry.await
                }
            },
            result = &mut retry => result,
        };
        match result {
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
        lease_id: i64,
        ttl_ms: u64,
        granted_at: Instant,
    ) -> DbResult<()> {
        let mut client = self.client.clone();
        let mut stream = Some(
            client
                .lease_keep_alive(lease_id)
                .await
                .map_err(|e| map_etcd_err("lease_keep_alive", e))?,
        );
        if !stream
            .as_ref()
            .is_some_and(|(keeper, _)| keeper.id() == lease_id)
        {
            return Err(DbError::Storage(
                "unexpected etcd keepalive lease ID".into(),
            ));
        }
        let ttl = Duration::from_millis(ttl_ms.max(2_000));
        let interval_ms = self
            .cfg
            .keep_alive_interval_ms
            .min((ttl_ms / 10).max(200))
            .max(100);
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
                tokio::select! {
                    res = stop_rx.changed() => if res.is_err() || *stop_rx.borrow() { return; } else { continue; },
                    _ = ticker.tick() => {}
                }
                let start = Instant::now();
                let remaining = deadline.get().saturating_duration_since(start);
                if remaining.is_zero() {
                    break;
                }
                let primary = keepalive(client.clone(), lease_id, stream.take());
                let reconnect = async {
                    tokio::time::sleep(ATTEMPT).await;
                    loop {
                        let fresh = keepalive(client.clone(), lease_id, None);
                        if let Ok(Some(result)) = tokio::time::timeout(ATTEMPT, fresh).await {
                            return Some(result);
                        }
                        tokio::time::sleep(RECONNECT).await;
                    }
                };
                // At most two requests are active. Losing streams are dropped,
                // so an old response cannot be paired with a newer send time.
                let reply = tokio::select! {
                    biased;
                    _ = tokio::time::sleep(remaining) => None,
                    reply = primary => reply,
                    reply = reconnect => reply,
                };
                if Instant::now() >= deadline.get() {
                    break;
                }
                let (seconds, reconnected) = match reply {
                    Some((active, sent, seconds, fresh)) if seconds > 0 => {
                        let validity = ttl.min(Duration::from_secs(seconds as u64)).mul_f64(0.8);
                        if !deadline.refresh(sent + validity, fresh) {
                            break;
                        }
                        stream = Some(active);
                        if fresh {
                            ticker.reset_after(RECONNECT);
                        }
                        (seconds, fresh)
                    }
                    Some(_) => break,
                    None => {
                        ticker.reset_after(RECONNECT);
                        (0, false)
                    }
                };
                tracing::debug!(target: "simpledb_lease_timing",
                    rpc_us = start.elapsed().as_micros() as u64,
                    ttl_secs = seconds, reconnected, "lease_keepalive");
            }
            deadline.expire();
        });
        self.keepers.lock().insert(lease_id, keeper);
        Ok(())
    }

    pub(super) async fn renew_if_held(
        &self,
        lid: i64,
        previous: &LeaseRecord,
        next: &LeaseRecord,
    ) -> DbResult<bool> {
        let claim = self.keys.ha_leader_claim();
        let term = self.keys.ha_term();
        let leader = self.keys.ha_leader();
        let term_value = next.term.to_string();
        let prior = enc_json(previous)?.to_vec();
        let value = enc_json(next)?.to_vec();
        let mut missing = false;
        loop {
            // Requests can outlive their local timeout. Guard the old value as
            // well as ownership so a delayed retry cannot roll back lease_seq.
            let guard = if missing {
                Compare::create_revision(leader.as_str(), CompareOp::Equal, 0)
            } else {
                Compare::value(leader.as_str(), CompareOp::Equal, prior.clone())
            };
            let txn = Txn::new()
                .when([
                    Compare::lease(claim.as_str(), CompareOp::Equal, lid),
                    Compare::value(term.as_str(), CompareOp::Equal, term_value.as_str()),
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
            let response = renew_transaction(|| {
                let mut client = self.client.clone();
                let txn = txn.clone();
                async move { client.txn(txn).await }
            })
            .await?;
            if response.succeeded() {
                return Ok(true);
            }
            // An ambiguous first attempt is a success only if all three keys
            // still agree at one linearizable revision.
            let ops = response.op_responses();
            let [
                TxnOpResponse::Get(owner),
                TxnOpResponse::Get(current),
                TxnOpResponse::Get(published),
            ] = ops.as_slice()
            else {
                return Err(DbError::Storage("incomplete lease renewal result".into()));
            };
            if !owner.kvs().first().is_some_and(|k| k.lease() == lid)
                || !current
                    .kvs()
                    .first()
                    .is_some_and(|k| k.value() == term_value.as_bytes())
            {
                return Ok(false);
            }
            if let Some(kv) = published.kvs().first() {
                return Ok(kv.lease() == lid && kv.value() == value);
            }
            // A caller may renew a newly acquired claim before publishing it.
            if missing || previous.lease_seq != 1 {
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
        // The second send releases only the original reply. Losing that
        // request would make an already durable renewal appear to time out.
        let release = tokio::sync::Notify::new();
        let mut original = true;
        let result = renew_transaction(|| {
            let first = std::mem::take(&mut original);
            let signal = &release;
            async move {
                if first {
                    signal.notified().await;
                    Ok(())
                } else {
                    signal.notify_one();
                    std::future::pending().await
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(4), result)
            .await
            .unwrap()
            .unwrap();
    }
}
