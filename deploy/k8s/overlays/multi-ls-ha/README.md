# SimpleDB Stateless Multi-LS HA Overlay (Kubernetes)

This Kustomize overlay deploys a **100% stateless Multi-LS HA SimpleDB cluster** backed by S3 + 3-member etcd v3:

- **Default WAL Durability (`etcd_pending` / Tier S-2)**: Sync batches $\le 64\text{ KiB}$ commit atomically in 3-member etcd Raft and archive asynchronously to S3 `.wpack` files (zero external `wal-voter` nodes required, immune to single-volume snapshot rollback).
- **Stateless DataNodes (`simpledb-node-{0,1,2}`)**: Ephemeral `emptyDir` L2 cache only (`readOnlyRootFilesystem: true`), booted identically via `simpledb data-node --managed-cluster=prod --node-id=$(POD_NAME)`. Every LogStream starts as an auto-promoting Replica; `preferred_primary` claims immediately while standbys wait `preferred_wait_ms` (600 ms).
- **Stateless Routers (`simpledb-router`)**: Booted via `simpledb router --managed-cluster=prod --distributed`, watching per-LS `ha/leader` leases from etcd with explicit `NoLeader` (`503` + `X-SimpleDB-Outcome: rejected`) protection.
- **Outcome Safety (`tx_receipt`)**: Writes automatically carry `X-SimpleDB-Tx-Id` and atomic short-TTL receipts; indeterminate post-dispatch failures return `SQLSTATE 08007` (`X-SimpleDB-Outcome: unknown`) and can be checked via `GET /v1/tx/status/{tx_id}`.

## Quick Start

1. Validate `cluster.json` offline:
   ```bash
   simpledb cluster validate --file cluster.json
   ```
2. Update S3 credentials in `../s3-etcd/secret-s3-etcd.yaml` and `storage_root` / `AWS_ENDPOINT_URL` in `cluster-configmap.yaml` & `kustomization.yaml`.
3. Deploy the overlay:
   ```bash
   kubectl apply -k deploy/k8s/overlays/multi-ls-ha
   kubectl -n simpledb wait --for=condition=complete job/simpledb-cluster-apply --timeout=120s
   ```
4. Inspect live cluster status (`serving`, `redundancy_restored`, `balanced`):
   ```bash
   kubectl -n simpledb exec simpledb-node-0 -- \
     simpledb cluster status --managed-cluster prod --coord-backend etcd --etcd-endpoints "$SIMPLEDB_ETCD_ENDPOINTS"
   ```

## Optional Dedicated WAL Voter Pool (`voter_pool` / Tier P)

For workloads requiring sub-millisecond dedicated NVMe log pools beyond etcd write bandwidth:

1. Deploy 3 dedicated `simpledb wal-voter --multi-ls` pods on separate AZs with unique physical disks (mTLS required).
2. In `cluster.json`, set:
   ```json
   "wal_durability": {
     "mode": "voter_pool",
     "voter_pool": {
       "endpoints": ["voter-0:9001", "voter-1:9001", "voter-2:9001"],
       "require_disk_binding": true,
       "boot_fence": true
     }
   }
   ```
3. Mount voter mTLS certificates (`--tls-ca`, `--tls-client-cert`, `--tls-client-key`) on `simpledb-node`.
4. Never restore an old volume snapshot in-place onto a live voter; for offline inspection use `simpledb wal-voter --multi-ls --restore-quarantine`.
