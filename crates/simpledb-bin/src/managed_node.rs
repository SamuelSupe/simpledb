//! Registration and process-lease maintenance for a managed DataNode.
use anyhow::Result;
use simpledb_catalog::EtcdGlobalCatalog;
use simpledb_common::cluster::{ManagedNodeRegistration, ManagedSession, PersistedClusterSpec};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

pub struct Registration {
    pub session: Arc<ManagedSession>,
    stop: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

impl Registration {
    pub async fn start(
        cat: Arc<EtcdGlobalCatalog>,
        initial: &PersistedClusterSpec,
        id: &str,
    ) -> Result<Self> {
        let spec = &initial.spec;
        let node = spec.node(id).ok_or_else(|| {
            anyhow::anyhow!("unknown node '{id}' in cluster '{}'", spec.cluster_id)
        })?;
        let mut reg = ManagedNodeRegistration {
            node_id: id.to_owned(),
            boot_id: uuid::Uuid::new_v4().to_string(),
            origin: node.origin.clone(),
            spec_generation: initial.generation,
            maintenance: false,
            updated_at_unix_ms: simpledb_common::now_unix_ms(),
        };
        let session = Arc::new(cat.managed_session(spec, &reg).await?);
        let ttl = (spec.ha.lease_ttl_ms / 1000).clamp(5, 60);
        let window = Duration::from_millis(ttl * 800);
        let start = Instant::now();
        let mut id_lease = cat.grant_node_lease(ttl as i64).await?;
        if !cat
            .register_ha_node(&reg, id_lease, session.binding_revision)
            .await?
        {
            cat.release_ha_lease(id_lease).await;
            anyhow::bail!("duplicate live node_id '{id}' is already registered");
        }
        if Instant::now() >= start + window {
            cat.release_ha_lease(id_lease).await;
            anyhow::bail!("node registration exceeded its safety window");
        }
        session.confirm_generation(id_lease, start + window, reg.spec_generation);
        let current = session.clone();
        let original = spec.clone();
        let (stop, mut stopped) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(ttl * 200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    _ = interval.tick() => {}
                }
                let attempt = async {
                    let sent = Instant::now();
                    let previous_generation = reg.spec_generation;
                    if current.lease_id() == Some(id_lease)
                        && let Some(remaining) = cat.renew_node_lease(id_lease).await?
                        && let Some(latest) = cat
                            .registered_spec(&reg, id_lease, current.binding_revision)
                            .await?
                        && current.lease_id() == Some(id_lease)
                    {
                        if latest.generation != reg.spec_generation {
                            simpledb_common::cluster::ManagedClusterSpec::validate_online_update(
                                &original,
                                &latest.spec,
                            )?;
                            let mut updated = reg.clone();
                            updated.spec_generation = latest.generation;
                            updated.updated_at_unix_ms = simpledb_common::now_unix_ms();
                            if !cat
                                .register_ha_node(&updated, id_lease, current.binding_revision)
                                .await?
                            {
                                current.invalidate();
                                anyhow::bail!("lost node identity during generation change");
                            }
                            reg = updated;
                        }
                        let until = sent + Duration::from_millis(remaining.min(ttl) * 800);
                        if current.renew_registration(
                            id_lease,
                            previous_generation,
                            reg.spec_generation,
                            until,
                        ) {
                            return Ok::<(), anyhow::Error>(());
                        }
                    }
                    // Never renew a locally expired session in place. A new lease ID fences
                    // every LS that was opened under the old registration, even after SIGSTOP.
                    tracing::warn!(node=%reg.node_id, boot=%reg.boot_id, id_lease, "registration expired or ownership changed");
                    current.invalidate();
                    let (latest, _) = cat
                        .get_ha_spec_with_rev()
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("missing managed spec"))?;
                    simpledb_common::cluster::ManagedClusterSpec::validate_online_update(
                        &original,
                        &latest.spec,
                    )?;
                    reg.spec_generation = latest.generation;
                    let sent = Instant::now();
                    let fresh = cat.grant_node_lease(ttl as i64).await?;
                    reg.updated_at_unix_ms = simpledb_common::now_unix_ms();
                    if !cat
                        .register_ha_node(&reg, fresh, current.binding_revision)
                        .await?
                    {
                        cat.release_ha_lease(fresh).await;
                        anyhow::bail!("node ID belongs to another boot");
                    }
                    if Instant::now() >= sent + window {
                        cat.release_ha_lease(fresh).await;
                        anyhow::bail!("new registration exceeded its safety window");
                    }
                    let previous = std::mem::replace(&mut id_lease, fresh);
                    current.confirm_generation(fresh, sent + window, reg.spec_generation);
                    cat.release_ha_lease(previous).await;
                    Ok(())
                };
                match tokio::time::timeout(Duration::from_millis(ttl * 500), attempt).await {
                    Ok(Ok(())) => continue,
                    Ok(Err(e)) => {
                        tracing::warn!(node=%reg.node_id, id_lease, "managed registration failed: {e}")
                    }
                    Err(_) => {
                        tracing::warn!(node=%reg.node_id, id_lease, "managed registration timeout")
                    }
                }
                current.require_verification(id_lease);
                interval.reset_after(Duration::from_millis(200));
            }
            current.invalidate();
            cat.release_ha_lease(id_lease).await;
        });
        Ok(Self {
            session,
            stop,
            handle,
        })
    }

    pub async fn close(self) {
        let _ = self.stop.send(());
        let _ = self.handle.await;
    }
}
