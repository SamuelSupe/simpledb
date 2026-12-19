# SimpleDB 受管 Multi-LS 部署、升级与验证

适用于三个 DataNode、三个日志流（LS）、每个 LS 一主一热备、两个分布式 Router、三成员 etcd Full 和共享 S3 或 MinIO。示例见 [Kubernetes 配置](../deploy/k8s/overlays/multi-ls-ha/cluster-configmap.yaml) 和 [进程部署](MULTI_LS_HA_IMPLEMENTATION.md#4-声明式配置与启动方式)。客户端仍使用 HTTP。

**先看能否读写，再看是否恢复冗余，最后看是否恢复均衡。** 单个 DataNode 退出会同时影响两个 LS。一个失去主，另一个失去备。剩余成员可以先恢复业务，在补齐热备之前仍处于降级状态。自动接管与 Router 调度器相互独立。共享存储无法替代存活的计算节点、etcd 多数派或足够的接管容量。

## 本次修复与行为边界

| 优先级 | 故障 | 当前行为 | 对应演练或检查 |
|---|---|---|---|
| P0 | 新建集群误用已有数据根、改错命名空间、引导中断 | 先写入可恢复的初始化记录，使用对象条件写绑定集群、etcd 身份、存储根及各 LS，再原子发布配置与放置。重试只接受匹配的存储身份 | `binding`、`--late-start`、`--legacy-bin` |
| P0 | Manifest、WAL 尾部索引或 LS 标记丢失 | 只有合法首次引导可以创建空 Manifest。已有 LS 需校验存储标记、Manifest 与日志连续性，回放到持久化边界才能发布主。损坏 LS 保持不可用，其他 LS 独立恢复 | `safety` |
| P0 | 旧主失租、节点 ID 被复用、主记录被删除 | 节点会话和 LS 租约分开。认领、发布、写入及关键元数据更新核对成员、租约和代次。旧会话失效后重新注册，旧写入者不能借用新会话 | `binding`、`session`、`watches`、`disaster` |
| P0 | Router 无主、写入决议响应丢失 | 路由有可信期限。已下发且结果不明的提交返回 `unknown`，不盲目重发非幂等决议。逐笔核对冷启动后的完整行集 | `traffic`、Router 提交响应丢失回归 |
| P1 | 迁主提前报成功、目标不可用、原主不能二次接管 | 先预检目标，再暂停新提交、排空并复核 LSN 和 WAL 序号。操作绑定目标启动身份。确认目标新任期可写、原主成为合格热备、在线 Router 路由一致后才报成功 | `controlled`、`capacity`、`cycles` |
| P1 | 补备成员未追平就晋升、临时主被移除、调度主失效 | 学习成员追平后才取得接管资格。常驻成员恢复时先安全移交临时主。调度器检查控制记录归属，更新时核对租约与版本 | `repair`、`controller` |
| P1 | 单个 etcd 端点失效、对象存储停顿 | 共享可响应的 etcd 成员连接。丢失多数派且租约失效后停止确认新写。按选择的 WAL 模式等待持久化，归档可重试 | `disaster`、`store_pause` |
| P2 | 状态误报、热迁移误判容量、部署抢跑 | 区分三个状态和首选主，报告每个 LS 的问题与每个节点的容量阻塞项。按进程所属 cgroup 采样，Kubernetes 等待受管配置发布后再启动服务 | `capacity`、`--late-start`、Kubernetes 冷启动 |

### 写入和重试

- 默认 `etcd_pending` 将符合条件、不超过 64 KiB 的非围栏 WAL 批次和索引原子提交到 etcd，后台再归档到对象存储。大批次、围栏标记走同步对象路径。归档前永久丢失全部相关 etcd 副本仍有数据丢失风险。
- `s3_sync` 同步等待对象写入和 etcd 有序索引发布。以上两种模式都不需要专用 WAL Voter，热备也不参加每次写入的投票。
- 未分发且可确定没有执行的请求可返回 `X-SimpleDB-Outcome: rejected`。已发出而无法确认决议的事务可返回 `unknown` 和 SQLSTATE `08007`。对支持幂等键的请求，保留原 `Idempotency-Key` 和完全相同的请求体。缺少可用回执时按业务唯一键对账，不能把超时当回滚。不要假设所有分布式写入都支持 `/v1/tx/status`。
- 单个 etcd 成员退出后，WAL 提交会放弃失效的首选连接。在原请求预算内只允许重试带相同槽位、内容、写入代次和租约条件的事务。不能据此重放整条 SQL。失去多数派时还可能出现网络超时，客户端仍须按未知结果处理。
- etcd 与对象的备份须覆盖同一可恢复历史。禁止用旧快照覆盖正在服务的集群、手工回退任期、强删认领或清空前缀。

### 主资格、同步写入与故障定位

节点保活遇到传输错误时暂停新认领和本地路由授权，在原有效期内复核同一个租约、节点注册和存储绑定。复核期间不会延长原期限。明确失去身份或超过本地期限后必须重新注册。LS 续租回复还要通过原主期限和 keeper 期限中较早的一个。重复续租遇到已写入的目标值时，在同一 etcd revision 复核认领、任期、发布租约、节点租约和存储绑定。

Router 将路由探测和报告发布分开，调度只消费已发布且仍新鲜的观测。若仅因观测超时无法分发，允许在剩余请求预算内等最多 500 ms 取得新的有效主路由。显式撤销、缺少有效主或发现更高任期时不会沿用旧地址。使用 `simpledb_route_expired_waits_total` 与 `simpledb_route_expired_recovered_total` 区分等待和恢复。

普通单行自动提交 INSERT 在具备显式主键、分区有效、无附加索引和复杂列规则等条件下，可合并为一次远端 1PC 调用。节点仍执行写门控、配额、纪元和 MVCC 检查，等待同步决议。IGNORE、UPSERT、多行、显式事务和带幂等键的请求保留原路径。通过 Router 的 `simpledb_dist_direct_inserts_total` 观察成功次数。可在启动 Router 或融合 Server 前设置 `SIMPLEDB_DIRECT_INSERT=off` 回退。此开关与 `--local-ops` 独立。

受管进程为 LS 续租预热通过线性读验证的 etcd 成员连接，复用已有 TLS 和鉴权。一次 keeper 或条件更新最多有两个尝试。首请求慢到剩余时间的四分之一或 100 ms（取较小者）时，可在原期限内向其他成员补发。补发前先在不同成员执行有时限的线性一致读，避免两次条件事务一起滞留在旧 Leader 上。选举中可在原期限内轮换探测，最多 8 次，只补发一次条件事务。探测成功不能延长租期。重建 keeper 流必须取得同一租约的正 TTL，LS 必须同时持有有效的 keeper、主记录和节点注册。慢成员有替代路径时可避免不必要的切换。若多数派无法及时返回证明，旧主必须按原期限停止服务。

以下开关在进程启动时读取。对照实验应在所有对应进程使用相同设置，并保留原写入持久性、租期和配额。

| 启动项 | 默认行为及对照方式 |
| --- | --- |
| `SIMPLEDB_HA_ALTERNATES` | 为受管 LS 启用独立成员连接和有上限的补发。设为 `off` 关闭预热和补发，仍校验有效期及身份 |
| `SIMPLEDB_PENDING_COALESCE` | 自适应非 voter 复制 WAL 在等待上一批持久化时收集请求，完成后只取已就绪请求。空闲首笔不加定时器。保留事务、租户、字节和控制操作边界。`legacy` 恢复上一版确认后增量收批，`off` 或 `0` 关闭该增量分支 |
| `SIMPLEDB_TSO_ALLOC_BATCH`、`SIMPLEDB_TSO_ADVANCE_BATCH` | 远程分配和推进分别控制。默认先取已到请求，低于目标时至多让出一次调度。`ready` 只取已到请求，`timed` 达目标即结束定时收集，`legacy` 恢复旧等待。当配置的等待为零时均只取已到请求 |
| `SIMPLEDB_WAL_ADMISSION` | 受管写入在排序前按确认均值、近期峰值和队龄计算 20–150 ms 余量，续租更新或失效唤醒，不越过原期限。`legacy` 恢复均值和轮询 |
| `SIMPLEDB_WAL_CONFIRMATION` | 受管 pending WAL 约在 40、150、350 ms 发起有界查证，第二次可换成员。缺少权威结果时仍返回未知，禁止重放 SQL。`legacy` 恢复原串行查证 |
| `SIMPLEDB_WAL_ARCHIVE_PACING` | 受管 pending 归档按 LS 错开，共享两个归档并发名额。仍有剩余数据时继续排空。`off` 关闭错峰与并发限制 |
| `SIMPLEDB_WAL_RECOVERY_BATCH` | 受管 pending WAL 每次最多读 8 个连续槽位，同一 revision 核对索引、epoch、路径和摘要。每个受管会话最多 16 个并发范围读。与归档交错时退回逐条解析，身份或摘要冲突即报错。`off` 使用逐条读 |

发生异常时先按节点、boot、LS、任期和 writer epoch 查找 `primary fenced first cause`，再关联 `HA renewal stopped`、`HA revoking primary lease` 和 `WAL persist failed`。同一实例可能收到多条后续错误。计划停机及迁主需单独标注。租约标识仅用于受控日志。在各主分片的 `/ls/<ls>/v1/metrics` 读取以下 `simpledb_wal_` 指标，计数器按同一任期取差。

| 指标后缀 | 排查用途 |
| --- | --- |
| `lease_admission_waits_total` | 临近主资格截止时，排序前等待续租的次数 |
| `proposal_attempts_total`、`proposal_retries_total` | etcd pending 槽位实际提议和重发次数 |
| `confirmation_probes_total`、`confirmation_resolved_total`、`proposal_unknown_total` | 查证次数、取得结论次数、查证后仍无结论次数。HTTP 未知结果另按响应统计 |
| `pending_fallback_total`、`archive_batches_total`、`archive_publish_us_total` | 同步后备路径、已发布归档批数和发布耗时 |
| `pending_snapshot_batches`、`pending_snapshot_oldest_ms` | 最近一次归档扫描时的积压和最老年龄，可能滞后。另看进程内 `pending_transactions` 和可见、持久 LSN 差 |
| `previous_batch_wait_us_total`、`overlap_batches_total`、`overlap_extra_txns_total` | 前批等待、重叠收批次数与期间增加的请求数。重叠时间不可再加到提议耗时上 |
| `collect_budget_us_total`、`collect_elapsed_us_total`、`collect_overshoot_us_total`、`collect_windows_total`、`collect_empty_total`、`collect_extra_txns_total` | 旧定时收批的预算、实耗、超时量、窗口、空窗和净增请求 |
| `proposal_elapsed_us_total`、`confirmation_elapsed_us_total`、`confirm_over_100ms_total` | 提议路径、并发查证耗时和持久化超过 100 ms 的批数 |

在 SQL 入口的 `/v1/metrics` 读取 `simpledb_dist_tso_local`，对远端分配与推进分别按 `simpledb_dist_tso_{alloc,advance}_{calls,requests,collect_us,rpc_us}_total` 取差。单阶段提交另看 `simpledb_dist_one_pc_rpc_us_total` 和 `simpledb_dist_one_pc_advance_us_total`。用 `HA alternate keeper`、`HA alternate CAS`、`HA slow renewal` 和 `HA promotion phases` 对齐切换时间线。定速压测按 `planned` 统计计划量，`unsent` 包含窗口末尾来不及发出的 `tail_unsent`，`within_100ms` 按计划时间起算。

### 管理状态与操作

运行 `simpledb cluster status --managed-cluster prod --format json`。命令成功表示读取到受管配置和观测信息，发布流量前仍需检查各项状态。

| 字段 | 含义 |
|---|---|
| `serving` | 各 LS 已有可信可写主，存在在线 Router，所有在线 Router 报告的代次和路由都与主一致，且 TSO 可用。预期两台 Router 时还要核对 `routers` 数量 |
| `redundancy_restored` | 每个主至少有一个同代、进度覆盖主持久化边界且参与竞选的合格热备。临时热备也可以计入 |
| `balanced` | 路由与冗余就绪，临时成员和在途操作已清空，各节点主数极差不超过 1。三个 LS 对应 `1 / 1 / 1` |
| `streams[].on_preferred_primary` | 当前主是否位于指定首选节点。主数均衡时仍可能为假 |
| `streams[].issues`、`node_health` | 区分未发布、主不可写、路由未收敛、缺备、迁移中等原因。查看 `admission_blockers`、`cpu_percent` 和各 LS 进度 |

`/v1/datanode/health` 用于存活检查，`/v1/datanode/ready` 用于节点就绪检查。Router 就绪使用 `/v1/ready`。首次建立回放身份需要默认 LS 可用。已经保存了匹配的回放身份后，默认 LS 故障时冷启动的 Router 可以服务不依赖该 LS 的查询，但整个集群仍会报告未就绪。

- `repair.enabled` 与 `balance.enabled` 默认均为 `false`。关闭时保留自动故障接管。长期缺备需要恢复原 DataNode，或启用补备并保证其他节点有余量。启用均衡后仍受稳定期、冷却时间与容量约束。CPU 无可信样本或使用率达到 85% 时暂停增加计划负载。
- 在线只允许调整 `preferred_primary`、`repair` 和 `balance`。读取 `mod_revision` 后执行 `simpledb cluster apply --file cluster.json --expected-revision REVISION`。不同配置使用过期修订会失败。首次创建指定修订号 `0`。节点 ID、地址、故障域、常驻成员及其顺序、LS 集合、存储根、默认 Cell、HA 和 WAL 参数不能这样更换。
- 计划迁主使用 `simpledb cluster handoff --managed-cluster prod --ls ls-0 --to simpledb-node-1 --max-wait-ms 5000`。按目标配置替换节点和 LS 名称。释放前失败会重新开放仍有写权限的源主。释放后客户端未获确认时，先查看 `handoffs`、`ops`、新任期和实际路由，再决定后续操作。

## 旧版受管集群升级

只适用于**已存在原受管 spec 和常驻放置、尚未绑定存储身份**的集群。独立 Cell、不同存储映射、丢失 etcd 元数据或正在进行中的迁移不能用此命令导入。

1. 先做可恢复备份并在隔离环境验证。保存原始 `cluster.json`、端点、前缀、路由和最终写入边界。恢复稳定常驻放置，确认没有临时成员或在途操作。
2. 进入维护窗口。排空事务，停止旧 Router 和 DataNode，禁用自动拉起，等待注册和主认领消失。保持原 etcd、对象存储和访问配置不变。
3. 用新版二进制和原配置离线接管。下面的 `etcdctl` 需要和 SimpleDB 使用相同端点及认证配置。取 spec 自身的 `mod_revision`，不能用整个 etcd 的当前 revision 代替。

```sh
set -eu
export ETCDCTL_ENDPOINTS="$SIMPLEDB_ETCD_ENDPOINTS"
key="${SIMPLEDB_ETCD_PREFIX%/}/_global/ha/spec"
revision="$(etcdctl get "$key" -w json | python3 -c 'import json,sys; print(json.load(sys.stdin)["kvs"][0]["mod_revision"])')"
simpledb cluster validate --file cluster.json
simpledb cluster apply --file cluster.json --expected-revision "$revision" --adopt-existing
```

4. 接管会核对放置、Manifest、活跃 SST 是否存在、未刷盘 WAL 的连续性和内容校验、写入代次与主认领。失败时保持停写，核对原因并恢复原始数据。不得通过删除元数据或更换前缀绕过检查。若响应丢失，先用 `cluster status` 和同配置的普通 `apply` 核实绑定是否已经生效。
5. 只启动新版受管 DataNode 和 Router。对照最终写入边界、原业务唯一键、两台 Router 的跨分片读写和热备进度，验证后再开放流量。已接收新写入的部署不可直接切回旧快照。

## 单进程受管 Server

三台机器分别执行以下命令。集群必须已经完成存储绑定，节点 ID 和内部监听端口与受管配置一致。示例沿用部署环境中的 etcd 地址、前缀和对象存储凭证。客户端通过 8000 访问，节点复制和分片服务通过 8080 访问。不要对外发布内部端口。

```sh
simpledb server --managed-cluster prod --node-id "$POD_NAME" \
  --coord-backend etcd --etcd-mode full --etcd-endpoints "$SIMPLEDB_ETCD_ENDPOINTS" \
  --listen 0.0.0.0:8000 --advertise-url "http://$POD_IP:8000" \
  --internal-listen 0.0.0.0:8080 --local-ops off
```

- 保留独立的 `router` 和 `data-node` 命令。已有独立 Cell 的三副本集群不能照此直接切换。新命令要求受管 Multi-LS 配置并隐含 `--distributed`，沿用单个 DataNode 的存储绑定、注册和动态放置。更换角色时先停止原进程，禁止重复注册。
- `--listen` 和 `--advertise-url` 指向 Router。显式覆盖原节点环境里指向 8080 的 `SIMPLEDB_ADVERTISE_URL`。`--internal-listen` 对应节点 `origin`。需要认证时按原部署传入 `--auth-enabled` 和管理凭证。SQL 入口使用 `--tls-cert` 等参数，内部监听使用 `--internal-tls-cert`、`--internal-tls-key`、`--internal-tls-client-ca`。Router 上游和 WAL voter 的客户端证书分别用 `--tls-*` 与 `--voter-tls-*` 配置。
- `--local-ops` 默认为 `off`。`read` 允许对已选中本机的 `Select`、`SelectKeys`、`PartialAgg` 和 `CellTask` 直接调用。普通表 HTTP、gRPC 扫描流、写入和事务决议继续走原路径。保留读偏好、快照、锁解析、访问控制、RPC 大小上限和持久化屏障。Router 和各 LS 共用进程 SQL 预算，查询及租户的默认配额不变。
- 可传 `--local-ops read --local-ops-file /run/simpledb/ops`。按完整文件原子替换，每秒重读。值 `off` 或文件不可用、无效时，新分发改走网络。在途调用仍按原路径完成。启动参数为 `off` 时文件无法扩大权限。可通过 8000 的 `/v1/metrics` 检查 `simpledb_local_ops_enabled`、`simpledb_local_candidate_total`、`simpledb_local_inflight` 和 `simpledb_dispatch_total`。`path="local"` 才是实际本地调用，`node` 是受管配置节点数组的零起始序号。
- 在 SQL 端口使用 `/v1/server/ready` 检查两个角色的联合就绪状态。Router 自身用 `/v1/ready`，节点内部用 `/v1/datanode/ready` 和 `/v1/datanode/health`。初次启动的默认 LS 未就绪时，内部角色仍可参与选主。维护时先摘除新会话，保留事务亲和，按上节命令将主分片迁给已追平的成员，再发 SIGTERM。建议预留至少 120 秒退出时间。排空超时要检查 WAL 和事务结果后再操作下一台。
- 遇到问题先通过文件关闭直调，再把入口切回健康的独立 Router。逐台恢复旧的 `data-node` 命令，每一步都检查路由报告、可服务状态和冗余。角色切换无需清空数据或重建 etcd。

### 验证本地读与持续负载

以下命令在本地 OrbStack Ubuntu 中从仓库根目录执行，依赖下节的工具和构建产物。压测脚本使用隔离的三个 etcd 进程、一个 MinIO 实例和随机回环端口。仅 SF1 测试需要 Python 包 `duckdb==1.4.3` 及其 `tpch` 扩展。输出目录必须不存在。

```sh
bin="${CARGO_TARGET_DIR:-target}/release/simpledb"
tests=crates/simpledb-bin/tests
python3 "$tests/managed_ha_drill.py" --bin "$bin" --topology fused \
  --local-ops read --late-start --scenario tso_pause local session cycles controller
python3 "$tests/managed_local_bench.py" --bin "$bin" --topology fused \
  --local-ops read --profile tpch-sf1 --output results/fused-read-sf1
python3 "$tests/managed_local_bench.py" --bin "$bin" --topology fused \
  --local-ops read --profile comparison --seconds 300 --output results/fused-read-oltp
```

各组保持相同 WAL 模式、机器资源、读偏好和配额。把最后两个命令中的部署参数依次换成 `--topology split2`、`--topology split3`、`--topology fused --local-ops off`，每组使用新目录。比较入口数、同进程部署及读直调的影响。`comparison` 先测均匀点查、本地主和远端主，再测同步单写和等比例混合读写。`--seconds` 指混合窗口长度。`oltp` 则按相同窗口分别测读、写和混合负载。缺省闭环，`--rate` 可指定全体线程总到达率。每组检查 `summary.json`、`metrics.jsonl`、`worker-*.jsonl`、`ledger-check.json` 和恢复后的 `recovered.json`。每条客户端记录依次为窗口、线程、序号、操作、入口、键、结果、相对发送时间和用时，后两项单位均为微秒。测试脚本本身不修改宿主机 cgroup，正式对比需为每对 Router 和 DataNode 或融合进程设置相同的节点资源限制。

## 复现故障演练

以下 `direct_insert` 用例检查并发同键、重复键、IGNORE、多行及幂等键回放。`member_stall` 依次暂停两个非 Leader 成员各 2.2 秒，检查暂停期间三个 LS 可写且任期不变，恢复后核对读写。该用例模拟连接未断但成员进程无响应，不能替代真实的 WAL 刷盘延迟注入。`lease_stall` 仅对演练创建的三个 etcd 进程发送暂停及恢复信号。在当前 2 秒 LS 租约配置下，检查约 350、900 ms 暂停后任期不变，2.4 秒暂停时三个旧主都不可写。对所有在途请求按主键核查，确认写不可丢，明确拒绝不可见，未知结果单独记录，重启后再次核对。

单独运行 `leader_turnover` 时，仅测试用 etcd 使用 50 ms 心跳、300 ms 选举超时。连续三次终止并重新加入当前 Leader，单次选举应小于 1 秒，LS 任期不变且每次恢复后均能确认写入。若选举本身超时，需另查多数派中断时长。该测试不更改 SimpleDB 的租期、配额或同步写入设置。

另一个针对丢回包的测试需要独立的测试用 etcd。设置 `SIMPLEDB_TEST_ETCD_ENDPOINTS` 后执行 `cargo test --locked --release -p simpledb-storage --test coord_etcd_full_and_proptest live_lost_renewal_reply_rechecks_registration_and_binding -- --exact --ignored`。同一续租事务写入成功后，分别替换成员租约和存储绑定，旧主不得靠重复的 leader 值重新取得资格。

原址重启时，上一个进程的 TSO 租约可能仍然有效。使用 etcd 选主的内嵌 TSO 在启动时保留 8 秒的重试窗口。遇到租约刚过期或已由另一台 Router 接管的情况，Router 重新发现主节点，避免向自身转发或抢占有效租约。

旧版接管和灾难演练冷启动后，脚本等待两台 Router 都注册、集群恢复服务与冗余，并在一秒内连续从两端读回预期行集。行集不符会立即失败。持续写入场景在两台 Router 都就绪后，按每笔请求的结果核对冷启动数据。

在隔离的 OrbStack Ubuntu 中从仓库根目录执行。准备 Rust 工具链、Python 3、支持 `--aws-sigv4` 的 curl、etcd 和 MinIO 可执行文件。[演练脚本](../crates/simpledb-bin/tests/managed_ha_drill.py) 使用随机回环端口、新的 etcd 数据目录和 MinIO 桶，不需要连接已有服务。`--logs` 必须指定不存在的新目录，省略时自动清理。日志目录可能包含测试服务数据，不能作为生产备份。

```sh
cargo build --locked --release --bin simpledb --bin simpledb-cli
export SIMPLEDB_CLI_BIN="${CARGO_TARGET_DIR:-target}/release/simpledb-cli"
bin="${CARGO_TARGET_DIR:-target}/release/simpledb"
drill=crates/simpledb-bin/tests/managed_ha_drill.py
python3 "$drill" --bin "$bin" --topology fused --local-ops read --wal etcd_pending \
  --scenario direct_insert member_stall lease_stall session disaster
python3 "$drill" --bin "$bin" --topology fused --local-ops read --scenario leader_turnover
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --release --workspace --no-fail-fast -- --test-threads=4
for mode in etcd_pending s3_sync; do
  python3 "$drill" --bin "$bin" --wal "$mode" --scenario recovery
  python3 "$drill" --bin "$bin" --wal "$mode" --scenario cycles --rounds 20
  python3 "$drill" --bin "$bin" --wal "$mode" --late-start \
    --scenario binding controlled capacity repair controller session watches safety store_pause disaster
  python3 "$drill" --bin "$bin" --wal "$mode" --scenario traffic --seconds 120 --faults 6
done
# 缩短 etcd 选举超时，让旧 WAL 连接失效时 LS 主任期仍可能保持不变。
ETCD_HEARTBEAT_INTERVAL=50 ETCD_ELECTION_TIMEOUT=300 \
  python3 "$drill" --bin "$bin" --wal etcd_pending --scenario disaster
# 如有旧版受管二进制，在独立环境生成旧数据并验证升级。
if [ -n "${OLD_SIMPLEDB_BIN:-}" ]; then
  for mode in etcd_pending s3_sync; do
    python3 "$drill" --bin "$bin" --legacy-bin "$OLD_SIMPLEDB_BIN" --wal "$mode" --scenario binding disaster
  done
fi
```

常规 Cargo 测试会跳过需要真实后端的用例。另行准备仅供测试的三成员 etcd 和空 MinIO 桶，设置 `SIMPLEDB_TEST_ETCD_ENDPOINTS`、`SIMPLEDB_TEST_S3_ENDPOINT`、`SIMPLEDB_TEST_S3_BUCKET`、`SIMPLEDB_TEST_S3_ACCESS_KEY` 和 `SIMPLEDB_TEST_S3_SECRET_KEY`，执行 `cargo test --locked --release --workspace --no-fail-fast -- --ignored --test-threads=1`。不得引向生产端点。

`recovery` 单独运行，在 `etcd_pending` 下启用异步灾备，在 `s3_sync` 下启用严格灾备。演练创建分区表、删除另一张表并跨分片写入，等待 MinIO 中的已归档 WAL 覆盖各主节点的写入边界。在最后一次写入前后各压实一个分片，验证 SST 已归档，同时覆盖仅回放 WAL、从 SST 继续回放 WAL 和完全压实三种恢复路径，然后停止所有计算进程和原三成员 etcd。使用全新的三成员 etcd 执行恢复计划、恢复和激活，核对表数及两台 Router 的完整行集，重放故障前的幂等请求并继续写入。该演练验证归档完成后的恢复，无法度量异步模式下尚未归档的写入损失。

每轮 `cycles` 先执行受控迁主，写入带幂等键的六行事务，随后强制终止新主。原主须以更高 term 和 writer epoch 接管。第二台 Router 重放相同请求时必须命中幂等结果，两台 Router 分别再写入六行并读回完整行集，再按原配置重启故障节点并检查热备。

`traffic` 的两个写入线程分别向一个 Router 按每秒 20 个六行请求计划发起写入。单独统计未发出的时间槽。故障后重启全部计算进程，通过两个 Router 对照逐笔结果，检查已确认事务、明确拒绝、未知结果、重复键、部分提交和实际值。脚本不会把未经核实的请求记为成功。

## 本次验证记录

在 `9336e3d1cbb8` 基线上验证本次工作区改动。环境为一台物理机上的 OrbStack Ubuntu，进程演练使用三个 etcd 3.6.5 成员、一个 MinIO、三个 DataNode 和两个 Router。每组演练独立分配地址、数据目录和桶，整个进程组限制为 5 核 CPU 时间和 6 GiB 内存。LS 租期设为 2 秒。计时包含探测、命令行状态读取及 SQL 请求，只反映本环境。

### 主备切换

每种 WAL 模式各运行 20 轮。每组依次强制终止 `dn-1`、`dn-2`、`dn-0`，分别覆盖 7、7、6 次。每次接管后验证更高任期和写入代次，跨 Router 重放同一幂等键，核对新增行及完整行集，再恢复原节点。每组初始 6 行，每轮净增 18 行，最终均为 366 行。

| 模式 | 通过 | 两端读回最慢 | 两端读写及幂等检查中位数 | 两端读写及幂等检查最慢 | 恢复冗余最慢 |
|---|---:|---:|---:|---:|---:|
| `etcd_pending` | 20/20 | 2.998 秒 | 2.890 秒 | 3.360 秒 | 5.753 秒 |
| `s3_sync` | 20/20 | 3.052 秒 | 2.885 秒 | 3.228 秒 | 5.582 秒 |

三项计时均从终止主进程前开始。恢复冗余还包括按原参数重启故障节点、等待热备就绪和双端读回。该计时不能用于推断节点不返场时自动补备所需时间。

### 持续写入和冷启动对账

每种模式运行 120 秒，期间轮流终止并重启 DataNode 共 6 次。两个 Router 合计计划 4,800 笔六行事务。来不及按时发起的请求单列，未计入已发送或明确拒绝。

| 模式 | 已发送 | 未按时发出 | 确认成功 | 明确拒绝 | 结果未知 | 未知中实际提交 | 冷启动后行数（含初始 6 行） |
|---|---:|---:|---:|---:|---:|---:|---:|
| `etcd_pending` | 4,643 | 157 | 4,056 | 583 | 4 | 0 | 24,342 |
| `s3_sync` | 4,349 | 451 | 3,691 | 648 | 10 | 2 | 22,164 |

全部重启计算进程后，两台 Router 返回相同的完整行集。7,747 笔确认成功的事务全部存在，1,231 笔明确拒绝的事务均未生效。14 笔结果未知的事务中，2 笔已提交、12 笔未提交。没有发现部分提交、重复主键或值不匹配。

### 故障与部署验收

| 场景 | 核实结果 |
|---|---|
| 工作区 | Release 常规测试 702 项通过，另用真实 etcd 和 MinIO 运行默认跳过的 15 项，均通过。Clippy 全工作区、全部目标以 `-D warnings` 通过 |
| 两种 WAL 模式 | 均通过中断引导、首选主晚启动、跨存储绑定冲突、并发迁主、超时撤销、容量不足、临时补备、控制器重选、节点会话失效和主记录删除。三类损坏分别阻止故障 LS 发布新主，其他 LS 仍可读。恢复原始数据并冷启动后，每组 126 行全部一致 |
| MinIO 暂停 | `etcd_pending` 的小事务在暂停期间确认，立即终止主进程后仍能读回。`s3_sync` 在暂停窗口内没有提前确认，恢复存储后读写通过 |
| etcd 主成员退出 | 使用 50 毫秒心跳和 300 毫秒选举超时做修复前后对照。修复前首次跨分片写返回 `08007`，冷恢复核对为未提交。修复后三个 LS 任期均未改变，首次写成功。再停止第二个成员，两个 Router 就绪检查均为 503，故障期写入均未生效。部分请求在客户端超时，按未知结果核对 |
| 旧版离线接管 | 两种模式均验证旧版集群不能通过普通 `apply` 覆盖。缺失 WAL 头时显式接管也会被拒绝，恢复原记录后接管成功。经后续故障和冷启动，每组 24 行一致 |
| Kubernetes | OrbStack 内的 kind v1.34.0，三个工作节点，etcd 3.5.17，外部测试 MinIO。空集群初始化时九个 Pod（含 Job）无重启。滚动替换三个 DataNode 和两个 Router 后，升级前的 6 行可读，新写入后共 12 行。默认策略下缩至两节点仍可读写，扩回并受控迁主后核对 18 行。显式开启补备与均衡、缩短宽限与冷却时间后，系统自动补齐两份热备，返场后清空临时成员并恢复首选主 `1 / 1 / 1`，双端核对 24 行 |
| 独立 Cell 回归 | 原址重启实际持有 TSO 租约的 Router，双端时间戳递增。暂停 etcd 多数派 2.5 秒期间，需登记的快照读未提前成功，恢复后同一请求完成，余额守恒 |
| [异步提交](PREPRODUCTION.md#故障注入及预期结果) | 12/12 通过。包含协调者退出、两台 Router 竞争恢复、主次预写与提交应答丢失、主次参与者分别超过 30 秒 RPC 截止时间。冷重启读回两端余额、验证无残留锁，并执行下一笔转账 |

### 验证边界

两组 20 轮切换和持续写入在修复 etcd 首选连接失效的重试路径前完成。此后重跑了两种模式的综合故障和旧版接管，另做了 etcd 换主对照。最后将原址重启时的租约等待扩展到独立 Cell 模式，并复验工作区、受管 Router、独立 Cell 和 Kubernetes 滚动升级。未追加长测轮数。

Kubernetes 使用相同的锁定依赖、发布构建和运行时镜像，构建阶段从本机缓存离线取依赖。异步提交故障注入用已安装的 HAProxy 在回环地址转接 h2c，普通客户端接口仍为 HTTP。单机模拟不覆盖跨可用区网络、独立磁盘和电源故障，也未部署独立的 WAL Voter 池。结果不构成生产 RTO 或 RPO 保证。
