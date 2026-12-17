# Managed Multi-LS on Kubernetes

This overlay runs two distributed Routers and three DataNodes. Each DataNode normally hosts one primary and one standby, with the standby for a given log stream on a different worker. Compute caches use `emptyDir`. The three etcd members use persistent volumes. All DataNodes share S3 or MinIO.

## Before applying

- Use an unused namespace, etcd prefix and object root for a new cluster. Do not apply the parent `s3-etcd` overlay separately. The child replaces legacy storage and topology variables that conflict with managed mode.
- Provide at least three schedulable workers and a default StorageClass for etcd. DataNode anti-affinity enforces different hostnames. Set `failure_domain` in [cluster-configmap.yaml](cluster-configmap.yaml) to match the actual placement. Hostname separation alone does not enforce three availability zones.
- Set `storage_root` in the same file. Set the image, region, optional `AWS_ENDPOINT_URL` and path style in [kustomization.yaml](kustomization.yaml). Supply the `simpledb-credentials` Secret through your deployment workflow. Replace the inherited [sample Secret](../s3-etcd/secret-s3-etcd.yaml) without committing credentials. The bootstrap Job also needs object access for conditional writes, reads and listing.
- For an existing unbound managed deployment, follow the [offline upgrade procedure](../../../../docs/MANAGED_HA_VALIDATION.md#旧版受管集群升级) first. Never initialize an empty etcd namespace over an existing object root.

## Bootstrap and check

Run from the repository root with the intended Kubernetes context selected. The optional offline validation reads the exact JSON embedded in the ConfigMap (requires `yq` v4).

```sh
overlay=deploy/k8s/overlays/multi-ls-ha
yq -r '.data."cluster.json"' "$overlay/cluster-configmap.yaml" > cluster.json
simpledb cluster validate --file cluster.json
kubectl apply -k "$overlay"
kubectl -n simpledb wait --for=condition=complete job/simpledb-cluster-apply --timeout=180s
kubectl -n simpledb rollout status statefulset/simpledb-node --timeout=180s
kubectl -n simpledb rollout status deployment/simpledb-router --timeout=180s
kubectl -n simpledb exec simpledb-node-0 -c simpledb -- \
  simpledb cluster status --managed-cluster prod --format json
```

The Job issues `cluster apply --expected-revision 0`. Repeating an identical apply verifies the existing binding and placements. DataNode and Router init containers wait until the managed spec is readable. They do not require an elected primary. If they keep waiting, inspect `kubectl -n simpledb logs job/simpledb-cluster-apply -c cluster-apply` and check the etcd quorum, bucket access and storage identity.

DataNode liveness uses `/v1/datanode/health`. Readiness uses `/v1/datanode/ready` on DataNodes and `/v1/ready` on Routers. Check `serving`, `redundancy_restored` and `balanced` independently and verify both Router reports. A newly elected primary can serve before its standby catches up. Look at `on_preferred_primary` separately for each stream.

Automatic failover is enabled. Automatic repair and balancing default to off. To change `preferred_primary`, `repair` or `balance`, read `mod_revision` from status and use `simpledb cluster apply --file cluster.json --expected-revision REVISION` in an administrative environment with the same credentials, prefix and endpoints. Update the deployment source to match. A ConfigMap edit alone does not publish a new generation. A planned migration uses `simpledb cluster handoff --managed-cluster prod --ls ls-0 --to simpledb-node-1` with a live, caught-up target.

## Durability and retry behavior

- `etcd_pending` is the default. Eligible non-fence WAL batches up to 64 KiB commit with their indexes in etcd, then archive to S3. Large batches and fence markers use the synchronous object path. Protect the etcd volumes and backups. Losing all pending copies before archival can lose acknowledged data.
- Choose `s3_sync` at creation to wait for the WAL object and its etcd index on every synchronous batch. Neither of these two modes requires a dedicated WAL Voter.
- The optional `voter_pool` mode requires three separate Multi-LS voters with persistent disks, mTLS, disk binding and boot fencing. This overlay does not deploy them. Do not restore old voter volumes in place.
- Before dispatch, an unavailable leader can return `X-SimpleDB-Outcome: rejected`. A lost commit response can return `unknown` (SQLSTATE `08007`). For supported idempotent writes reuse the original `Idempotency-Key` and identical request. Only use transaction status for operations that actually issued a compatible receipt. Reconcile other ambiguous outcomes by business key before retrying.
