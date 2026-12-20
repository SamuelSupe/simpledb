Use [native_ops.py](../deploy/native/k8s/native_ops.py) in a dedicated namespace. One StatefulSet runs the cluster. The Meta group and each Data group maintain three voters. HTTP readiness controls SQL traffic. Meta separately authorizes each maintenance step.

For an existing cluster that has lost its volumes, follow [cluster recovery](docs/cluster.html#part-13). An empty-volume bootstrap creates a new cluster.

## 1. Prepare the deployment

The [StatefulSet template](../deploy/native/k8s/statefulset.yaml) uses Parallel pod management, OnDelete updates and retained volumes. The SQL service selects ready pods. The headless internal service publishes addresses before readiness so peers can elect leaders. The operations tool sets the replica count.

Build on Linux with an approved CA bundle that includes any private S3 CA. Prepare an empty build context.

```bash
cargo build --release --locked -p simpledb-bin --bin simpledb
ctx=$(mktemp -d)
cp "${CARGO_TARGET_DIR:-target}/release/simpledb" "$ctx/"
cp deploy/native/k8s/{Dockerfile,native-start} "$ctx/"
cp "$APPROVED_CA_BUNDLE" "$ctx/ca-certificates.crt"
docker build --network none -t "$TAG" "$ctx"
```

Use an immutable image digest. Local `kind-` contexts also accept non-latest tags in `local/`. The example assumes the DNS suffix `cluster.local`. Match certificates and addresses to your domain. Use a StorageClass that supports file locking, directory sync, volume topology and writes by UID/GID 10001.

Prepare a trusted inventory keyed by Kubernetes node name. Match each UID to its API object and each zone to the node label. Record the physical host separately. Multiple virtual machines on one physical host count as one placement.

```json
{
  "worker-a": {"uid":"c1d8284d-31b1-4924-b54b-67355c85fbde","host":"rack4-server1","zone":"az-a"},
  "worker-b": {"uid":"0f244a81-042f-4282-bd13-3d7258d53624","host":"rack5-server1","zone":"az-b"},
  "worker-c": {"uid":"a3b66737-b40a-4ec8-827c-7298467b831b","host":"rack6-server1","zone":"az-c"},
  "worker-d": {"uid":"f599e889-5ae6-43d0-99a9-78374aef49a4","host":"rack7-server1","zone":"az-d"}
}
```

Create the following objects in the dedicated namespace using your credential management system.

| Object | Contents |
|---|---|
| Secret `simpledb-runtime` | A random `peer.key` of at least 32 bytes, internal `ca.crt`, client-facing `sql.crt` and `sql.key`, and `auth.json` with authentication enabled and an admin token. |
| Secret `simpledb-peers` | A dedicated certificate and key for each ordinal. Each leaf must support client and server authentication and cover loopback and the pod DNS name. |
| ConfigMap `simpledb-leaves` | Each public leaf certificate in PEM format. Each new member needs a unique fingerprint. |
| Secret `simpledb-objects` | S3 region and credentials scoped to the cluster prefix. Set a custom endpoint for compatible storage. Verify HTTPS and conditional writes before deployment. |

Expose SQL over HTTPS on port 8080. Reserve 9300 for internal mTLS. The optional [MySQL proxy](../deploy/native/k8s/mysql-proxy.yaml) uses native identity discovery, a read-only CA mount and ClientIP affinity for interactive transactions. Restrict the [operator role](../deploy/native/k8s/operator-role.yaml) to the operator identity. Keep other controllers from changing the image or replica count during operations.

## 2. Create and resize the cluster

Use Bash, Python 3 and kubectl in a trusted environment. Verify the context, namespace and unused S3 prefix. Record the job UUID for each operation before continuing.

```bash
ops=(python3 deploy/native/k8s/native_ops.py --context "$CONTEXT" --namespace "$NS" --inventory "$INVENTORY")
new_job() { python3 -c 'import uuid; print(uuid.uuid4())'; }
boot=$(new_job)
"${ops[@]}" --job-id "$boot" bootstrap --hosts worker-a worker-b worker-c \
  --root "$UNUSED_S3_PREFIX" --image "$IMAGE_DIGEST" --groups 12 --storage-class "$STORAGE_CLASS" \
  --placement require_three_zones --mode balanced
"${ops[@]}" status
add=$(new_job)
"${ops[@]}" --job-id "$add" expand --host worker-d
"${ops[@]}" status
```

Defaults are balanced recovery, preferred zone separation, twelve Data groups and a 16 GiB request per volume. Select strict recovery at bootstrap when every acknowledged write must be recoverable from S3. Size the volumes for your workload.

The tool verifies pods, hosts and PVC identities before issuing a one-time empty-volume permit. SQL starts accepting traffic after the initial recovery point is published. Before adding a node, prepare its certificate and inventory entry. Wait for membership completion and SQL readiness before the next expansion.

For removal, read the last entry in `plan.bindings` and use its `member.id`. A pod ordinal need not equal a node ID.

```bash
drain=$(new_job)
"${ops[@]}" --job-id "$drain" shrink --node-id "$LAST_NODE_ID"
"${ops[@]}" status
```

Shrink by one node at a time and keep at least three. The tool waits for Meta to authorize shutdown and checks pod identity, traffic removal and PVC ownership. It retains the PVC. Isolate and archive old volumes before reusing an ordinal. New members need fresh node and store IDs and a new certificate.

## 3. Roll out, roll back or resume

```bash
roll=$(new_job)
"${ops[@]}" --job-id "$roll" rollout --image "$NEXT_IMAGE_DIGEST"
# Resume only after an interruption or an explicit pause
"${ops[@]}" --job-id "$roll" resume
```

The tool checks `simpledb cluster native-format` in a temporary pod before updating the template. A rolling upgrade or rollback requires matching formats. Test interoperability, recovery and rollback between the specific releases.

| State | Required action |
|---|---|
| registered or scheduled | Verify workload UID, host, certificates, volume, template and format. Correct configuration under the same job ID. |
| Quiescing | Allow existing transactions to finish and leaders to transfer. Wait for Meta and publishing ownership to move before stopping a process. |
| Offline | Wait for endpoint removal and a fresh check of all voters, terms, disk space, replication progress and S3 ownership. |
| deleted | The tool deletes only the matching pod using UID and resource version. Recheck the actual pod on conflict before resuming. |
| Completed | The replacement must use the original PVC and store, pass all group barriers, and report the expected image and service readiness. |
| Inconclusive | A restart or process replacement invalidates the permit. Resume to create a fresh maintenance sub-job after replica recovery. |

Use `status` to inspect `plan.pending`, `membership.job`, `membership.blocked` and `directory.fleet`. A stop permit never authorizes volume deletion. Stop maintenance if quorum is lost.

### Bare-metal maintenance

On bare metal only, collect the node, store, process instance and format from native status. From a different active node, use the [membership arguments](docs/cluster.html#part-14) and current revision.

```bash
simpledb cluster membership "${PEER[@]}" maintain --job-id "$JOB" --revision "$REV" \
  --target "$NODE" --store-id "$STORE" --instance "$INSTANCE" --format 1
simpledb cluster membership "${PEER[@]}" status --job-id "$JOB"
# Wait for Offline, then use the revision returned by status
simpledb cluster membership "${PEER[@]}" permit --job-id "$JOB" --revision "$OFFLINE_REV"
```

Restart the authorized process immediately after the final recheck. Reopen the original volume without bootstrap or join flags. Wait for completion before proceeding.

## 4. Diagnostics and shutdown

- `native-live` checks the local internal mTLS listener. Slow S3 or remote quorum loss alone does not indicate local process failure.
- `/v1/ready` checks SQL availability, recovery proof and drain state. Consult `groups`, `restoring`, `mount_errors` and the active Meta job to assess individual voters.
- SIGTERM stops new traffic, drains accepted work and attempts to transfer leadership. The default deadline is eight seconds. The template sets 25 seconds with a 40-second pod grace period. Reconcile unknown results by original request identity after a timeout.
- Rotate pinned peer certificates through drain, isolation and admission under a new identity. Verify power-loss recovery and network behavior on independent hardware before production.

## 5. Recorded verification

The project tested Kubernetes v1.34.0 in OrbStack Ubuntu with four worker containers simulating zones on shared hardware. These exercises cover orchestration and recovery behavior.

| Scenario | Recorded result |
|---|---|
| Balanced, three groups | Fixed missing CA roots, resumed expansion after Meta registration, and rejected an incorrect shrink target. |
| Rolling update | Resumed after authorization and deletion. A stale UID conflicted and left the replacement pod intact. |
| Retirement and restart | Retained the PVC, rejected direct volume reuse and renewed an invalid permit. Verified 90 rows. |
| Strict, twelve groups | Verified 100 rows after an upgrade, expansion, shrink and request replay. |
| Missing Data log | SQL returned 200 but Meta blocked the next maintenance step until all 13 groups recovered. |
| SIGTERM | New traffic received 503 while an existing transaction committed. All three entry points read the row after restart. |
