# 原生集群部署和受控升级

用 [native_ops.py](../deploy/native/k8s/native_ops.py) 操作一个独立命名空间。一个 StatefulSet 承载 N 个融合进程。M 和每个 D 各自维持三个投票成员。**HTTP 就绪只决定入口流量，下一次维护必须取得 M 的单独授权。** 运维机可退出，副本、作业和投票关系以 Raft 状态为准。Kubernetes 保存 Pod 与卷映射以及编排进度。

本手册面向全新原生集群。需要恢复已毁集群时先读[恢复和退役说明](NATIVE_CLUSTER.md)，沿用已验证的源根、隔离证明和新代际。禁止把空盘 `bootstrap` 当成恢复。

## 1. 上线前准备

[工作负载](../deploy/native/k8s/statefulset.yaml)使用 Parallel、OnDelete 和双 Retain。SQL Service 只接就绪 Pod，内部无头 Service 使用 `publishNotReadyAddresses`，让初次选举独立于 SQL 就绪。机制参见 [StatefulSet 文档](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)和[服务发现规则](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/)。模板默认副本数为 0，使用工具生成实际部署。每台默认上限 4 CPU、6 GiB，查询和租户配额沿用服务默认值。

1. 在 Linux 构建原生二进制。镜像上下文使用单独的空目录，仅放下列文件。对象存储客户端需要系统信任根。SQL、内部通信和 S3 的 CA 可各自独立。私有 S3 CA 也要包含在镜像的根包内。

```bash
cargo build --release --locked -p simpledb-bin --bin simpledb
ctx=$(mktemp -d)
cp "${CARGO_TARGET_DIR:-target}/release/simpledb" "$ctx/"
cp deploy/native/k8s/{Dockerfile,native-start} "$ctx/"
cp "$APPROVED_CA_BUNDLE" "$ctx/ca-certificates.crt"
docker build --network none -t "$TAG" "$ctx"
```

2. 通过正常发布流程取得镜像摘要。工具按 `仓库@sha256:64位十六进制` 接收。只有本地 `kind-` 上下文可用 `local/` 下的非 latest 标签。示例按 `cluster.local` DNS 域编排，其他域需同步调整服务地址与证书。准备支持持久化、文件锁、目录同步和卷拓扑约束的 StorageClass。示例需要卷内 UID/GID 10001 可写。应评估每台主机磁盘余量、预期追赶流量、设备失效域及快照空间。
3. 使用可信的宿主机台账，在运维机准备 `inventory.json`。键是 Kubernetes Node 名，`uid` 与 API 对象一致，`host` 是外部资产系统确认的底层物理机 ID，`zone` 必须匹配 `topology.kubernetes.io/zone`。同一物理机的多个虚拟节点只能占一个位置。建群和变更会检查台账，容器也会核对调度主机名与卷绑定。系统无法独立推断虚拟机背后的真实物理拓扑。

```json
{
  "worker-a": {"uid":"c1d8284d-31b1-4924-b54b-67355c85fbde","host":"rack4-server1","zone":"az-a"},
  "worker-b": {"uid":"0f244a81-042f-4282-bd13-3d7258d53624","host":"rack5-server1","zone":"az-b"},
  "worker-c": {"uid":"a3b66737-b40a-4ec8-827c-7298467b831b","host":"rack6-server1","zone":"az-c"},
  "worker-d": {"uid":"f599e889-5ae6-43d0-99a9-78374aef49a4","host":"rack7-server1","zone":"az-d"}
}
```

4. 在专用命名空间预置下列对象。密钥由受信凭据系统分发，禁止加入仓库、命令参数或 ConfigMap。空白示例中的 `NS` 替换为实际命名空间。证书链须能被对应 CA 验证。

| 对象 | 内容 |
|---|---|
| Secret `simpledb-runtime` | `peer.key` 为至少 32 个随机字节的集群密钥，`ca.crt` 为内部 CA，`sql.crt` 和 `sql.key` 覆盖客户端访问名，`auth.json` 含 `auth_enabled=true` 和强随机 `admin_token` |
| Secret `simpledb-peers` | 每个序号一对 `simpledb-0.crt`、`simpledb-0.key` 等文件。叶证书支持 clientAuth 和 serverAuth，SAN 包括 `127.0.0.1` 及 `simpledb-0.simpledb-internal.NS.svc.cluster.local`。进程只挂载自己的两份文件 |
| ConfigMap `simpledb-leaves` | 对应的单张公开 PEM 叶证书，如 `simpledb-0.crt`。工具计算 DER 的 SHA-256，作为节点身份的一部分。新成员不可复用当前或已退役成员的指纹 |
| Secret `simpledb-objects` | S3 环境配置。配置 `AWS_REGION`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`，兼容存储另配 `AWS_ENDPOINT_URL`。只授予该集群对象根所需权限。生产使用 HTTPS，部署前验证条件写行为 |

5. 对外只暴露 SQL 的 HTTPS 8080。9300 为内部双向 TLS 端口。SQL 请求继续绑定集群 UUID 和代际。若需要标准 MySQL 客户端/驱动接入，可在集群前端部署可选无状态代理 [`deploy/native/k8s/mysql-proxy.yaml`](../deploy/native/k8s/mysql-proxy.yaml)（启用 `--require-native`、只读挂载 `simpledb-runtime` 中的 `ca.crt`，并依赖 `simpledb-sql` Service 的 `ClientIP` 会话亲和性保持交互式事务与 SQL 会话粘性）。允许数据库节点相互访问、解析 DNS 和访问对象存储。安装[运维角色示例](../deploy/native/k8s/operator-role.yaml)并只绑定外部运维身份，另授集群级 Nodes 的 list 权限。运维身份有 exec 和建 Pod 权限，按集群管理员保护。业务和监控身份不应有改 StatefulSet、ConfigMap、删除 Pod、执行命令或修改凭据的权限。数据库 Pod 不挂载 Kubernetes 访问令牌。禁止 HPA、GitOps 控制器等绕过工具改副本数或镜像。PDB 无法代替逐组检查。

## 2. 创建和扩缩

以下为 Bash 示例，在装有 Python 3 和 kubectl 的受信环境执行。使用独立且持久记录的作业 UUID，先校验目标上下文、命名空间和 S3 前缀。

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

默认 `balanced`、`prefer_zone`、12 个 D 组。需要仅凭 S3 恢复所有成功写时，建群指定 `strict`。省略 `--size` 时每卷请求 16 GiB，生产按实际容量设置。初始三票优先分散 AZ。第一个阶段只调度 Pod 和卷，工具在确认 Pod、主机、声明归属、实际 PVC UID 后发放一次性空卷票据。原清单此后固定。重启只按原卷绑定打开。首次发布完成前 SQL 不接请求。

扩容前准备新序号的证书和新主机台账。工具先向 M 登记新节点，成功后才增加一个 Pod。等待成员作业完成和新 SQL 入口就绪。自动均衡与后续修复独立观察。更多节点按相同步骤逐台执行。缩容前用 `status` 找到 `plan.bindings` 的最后一项，读取 `member.id`，序号与节点 ID 不能混用。

```bash
drain=$(new_job)
"${ops[@]}" --job-id "$drain" shrink --node-id "$LAST_NODE_ID"
"${ops[@]}" status
```

每次只减一台，最少保留三台。M 完成排空并签发与集群、节点、卷、进程和作业匹配的 `stop` 后，工具再次核实真实 Pod、PVC 和服务摘流，再用 StatefulSet UID、resourceVersion 和原副本数作前置条件。工具不删除 PVC。复用序号前由存储管理员独立归档、隔离并解除旧卷与该名称的绑定，重新签发新叶证书。新节点使用全新 ID 和 store ID。保留需恢复的旧卷，尤其要检查 StorageClass 删除声明时的回收策略。Pod 复核和控制器缩容属于两个 API 操作，需保持外部写入者互斥。

## 3. 升级、降级和中断续跑

```bash
roll=$(new_job)
"${ops[@]}" --job-id "$roll" rollout --image "$NEXT_IMAGE_DIGEST"
# 仅在工具中断或主动暂停后执行
"${ops[@]}" --job-id "$roll" resume
```

工具先在不挂载业务凭据的临时 Pod 中运行 `simpledb cluster native-format`，核对当前节点的同一格式号，随后更新 OnDelete 模板。首版格式号 1 涵盖内部协议、日志、快照和恢复清单。只允许同格式滚动和回滚。不同格式的升级需要先交付双解码和全员确认机制，首版直接拒绝。禁止让不兼容的旧二进制打开新卷。上线新版本前仍需运行实际相邻版本的互通、恢复和回滚测试。

| 状态 | 放行条件 | 失败时的动作 |
|---|---|---|
| `registered` 或 `scheduled` | 核对工作负载 UID、物理机、证书、卷、模板和格式 | 修正配置，沿用同一作业 ID |
| `Quiescing` | 每组先过一次 ReadIndex 和三票检查。目标停止接纳新业务，保留既有事务的提交与回滚路径。读者、提交任务和 D 上的保护全部清理，逐组转主，最后交接 M 及恢复根发布权 | 不停进程，不并行排空，等待持有事务和发布权释放 |
| `Offline` | M 已记录停机前所有组的屏障。工具等待 SQL Service 对应 EndpointSlice 摘流，再请求 `permit` 复核实际三票、任期、配置、持久与应用位置、可用空间和 S3 所有权 | 旧作业状态不能代替现场复核。任何一票不健康都拒绝授权 |
| `deleted` | 只对匹配的旧 Pod 发起一次带 UID 和资源版本的 [DeleteOptions](https://kubernetes.io/docs/reference/kubernetes-api/definitions/delete-options-v1-meta/) 请求。使用 [kubectl delete --raw](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_delete/) 传入请求体 | API 冲突时核对实际 Pod，再续跑。不得改用裸名称删除 |
| `Completed` | 新进程使用原 PVC 和 store。重新取得全部组固定屏障，三票任期、配置、持久位、应用位和 Leader 进度均合格，初次确认后再间隔 550 ms 检查三次，期间进程集合稳定。工具另外核对新 Pod UID、镜像与服务就绪 | HTTP Ready 但 D 日志缺失、挂载失败或快照未装完时，下一台仍被阻止 |
| `Inconclusive` | 容器在原 Pod 内重启，或发出许可前进程更换。旧许可失效。M 确认当前副本已恢复后才能释放维护锁 | 再次执行 `resume`，对该序号创建新的维护子作业并从头核对 |

工具支持 `--pause-after admitted`、`--pause-after drained`、`--pause-after authorized`、`--pause-after deleted` 和 `--pause-after verified`，这些全局参数放在子命令前。使用 `status` 查看 `plan.pending`、`membership.job`、`membership.blocked` 和 `directory.fleet`。编排进度存在 `simpledb-plan`，所有替换写都要匹配资源版本。M 用作业 UUID 和目录版本串行化成员变更。停机许可不允许删卷，替换失效磁盘需要新的成员身份。丢失多数派时停止维护并按灾备手册处理。

**裸机维护**使用相同的 M 流程。先在目标执行 `cluster native-status`，记录 `node`、`store_id`、`instance` 和 `native_format`。在其他在役节点使用[成员管理参数](NATIVE_CLUSTER.md)发起维护。下例仅适用于未绑定 Pod 的裸机，部署在 Kubernetes 内请使用完整编排。

```bash
simpledb cluster membership "${PEER[@]}" maintain --job-id "$JOB" --revision "$REV" \
  --target "$NODE" --store-id "$STORE" --instance "$INSTANCE" --format 1
simpledb cluster membership "${PEER[@]}" status --job-id "$JOB"
# 等待 Offline，再取 status 返回的当前目录版本
simpledb cluster membership "${PEER[@]}" permit --job-id "$JOB" --revision "$OFFLINE_REV"
```

只在最后一次复核成功后立即重启对应进程。原盘启动不传 `--bootstrap` 或 `--join`。作业回到 Completed 后才可继续。遇到超时或失联先重新查证，不能凭时间推断许可有效。

## 4. 诊断和退出

- `native-live` 通过 127.0.0.1 对本机内部端口发起 mTLS 请求。只验证本机可调度及响应。内部关键任务意外退出会结束融合进程，可由 kubelet 拉起。S3 变慢、Leader 不在本机、远端丢失多数本身不触发该故障。
- `/v1/ready` 验证 SQL 入口、当前代际恢复证明和摘流状态。它不证明本机是健康投票成员。以 `native-status` 的 `groups`、`restoring`、`mount_errors` 和当前 M 作业为准。检查已发布位置与各组滞后量，避免误把后台积压当成已备份。
- SIGTERM 先摘流，等待已接收的请求和异步提交，再尝试交接领导权。进程共享一个截止时间，默认 8 秒，模板为 25 秒，Pod 宽限 40 秒。超过截止时间按异常退出恢复并通过原请求身份查证未知结果。正常滚动在发送信号前已完成受控排空。单独的 SIGTERM 无权启动下一次维护。
- 同一物理机上的虚拟实验只能验证流程。部署前还需在真实独立设备和故障域验证同步刷盘、网络延迟与断电恢复。运维角色和编排器约束不能阻止集群管理员直接调用 Kubernetes API。当前只支持在新节点加入时换发内部叶证书，按排空、隔离、可信新身份加入流程轮换。不得在运行中直接替换已固定的证书。

## 5. 已执行验证

OrbStack Ubuntu 内建立专用 Kubernetes v1.34.0 集群。四个独立 worker 容器模拟四个 AZ，共享物理设备。使用独立 MinIO、命名空间、证书、对象前缀和持久卷。数据库进程没有配置外部协调服务。Kubernetes 自身的控制平面单独运行。

| 场景 | 观测 |
|---|---|
| Balanced，3 个 D，3→4→3 | 新集群首次镜像缺系统信任根，三个入口保持未就绪。补齐信任根后按原卷和原引导身份恢复。扩容在 M 登记后暂停，实际 Pod 数仍为 3，续跑成功。选错缩容节点被拒绝 |
| 四台逐台升级 | 管理工具分别在许可、删除后退出。重发旧 UID 的删除由 API 返回 Conflict，同名新 Pod 保留。所有节点按顺序回报新进程及完整屏障 |
| 退役与重启 | 排空停在已签发凭证时，退役成员管理请求被拒绝。续跑只缩掉最高序号，保留 PVC。尝试直接复用该卷被拒绝。再升级时容器在原 Pod 内重启，旧许可失效，经新子作业完成。累计核对 90 行 |
| Strict，12 个 D，三台升级和 3→4→3 | 从空卷启动，先通过认证入口写 24 行。升级、扩容及缩容后重发原请求并追加数据，最终逐行核对 100 行 |
| SQL 已就绪但数据副本缺失 | [native_maintenance.py](../crates/simpledb-bin/tests/native_maintenance.py) 的 `--groups 12 --missing` 分别验证两种模式。暂时移开目标的 D 日志，HTTP 返回 200，M 拒绝下一次维护。放回原日志后，所有 13 个组均确认通过 |
| SIGTERM | `--sigterm --mode strict` 在持有显式事务的 M Leader 上触发退出。入口先返回 503，原事务成功提交，本次退出 0.668 秒，原盘重启后三个入口均查到该行 |
