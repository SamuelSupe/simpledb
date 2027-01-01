# SimpleDB 原生 Multi-Raft 集群

本文说明 SimpleDB 原生 Multi-Raft 集群的架构、编译、引导、数据组恢复、S3 备份恢复与在线运维（零外部 etcd 依赖）。

生产部署与变更见[原生集群部署和受控升级](NATIVE_OPERATIONS.md)。内部 HTTPS 节点须分别设置 `peer_cert_sha256`，值为本机 mTLS 叶证书 DER 摘要的 32 个字节组成的 JSON 数组。Kubernetes 工具从已核对的公开叶证书生成。回环 HTTP 测试无需这个字段。

## 离线检查与建群清单生成

```sh
# 按需生成 1 / 3 / 5 投票副本的规范化建群清单（默认 3 票）
simpledb cluster init-native --voters 3 --streams 3 --dr-root s3://my-bucket/native-prod --output cluster.json

# 离线校验清单（可选 --voters <1|3|5> 断言投票副本数）
simpledb cluster validate-native --file deploy/native/cluster.example.json --voters 3
```

[示例清单](../deploy/native/cluster.example.json)使用本地回环地址模拟三个故障域，不能作为生产隔离证明。部署时为每个集群、引导作业及卷生成新的 UUID，指定真实主机标识、节点地址与独立于节点的 S3 前缀。凭据不写入清单。`validate-native` 只校验清单并输出规范化摘要及初始组布局，不创建卷、不发布恢复根、不授予成员资格。

建群时按名称排序固定 LS 的组号，Meta 使用组号 1。自 v2.6.0 起，每组支持配置 **1、3 或 5 个持久化投票副本**（默认 3 票，通过 `init-native --voters <1|3|5>` 生成清单，3/5 票组初始放置在独立主机上；5 票容忍 2 台故障并在健康多数派投票中优先选取最高任期 Leader）。第一项可用于优先发起选举，实际 Leader 由 Raft 决定。新增主机不自动获得投票权。默认 `placement=prefer_zone`，需要强制三个已知可用区时设置 `require_three_zones`。`dr.mode` 默认 `balanced`，也可显式设置 `strict`。主机地址、存储身份和角色须通过同一验证。恢复时递增代际，旧会话必须重新连接。

## 共识运行时

`simpledb-consensus` 使用 raft-rs 0.7 和 Raft Engine 0.4。每台节点的 Meta 与 Data 使用独立的 Tokio 运行时、同步日志引擎和发送预算。投票、心跳与 ReadIndex 保留发送并发，快照单独限流。内部请求和响应绑定清单摘要、代际、发送及接收节点、路径和随机请求标识，用集群密钥做 HMAC-SHA256 认证。自 v2.5.2 起，防重放窗口扩展至完整双倍偏斜窗口（125 秒，未过偏斜窗口条目永不提前过期），按 `(from, nonce)` 均匀分布到 16 分片（总容量 1,048,576 条）消除单热节点误拒，且所有生产内部 RPC 严格拒绝尾随字节（`reject_trailing_bytes`）。HMAC 不提供内容保密，跨不可信网络须使用加密链路。认证密钥至少 32 字节，独立于 SQL 凭据。

同一个日志引擎中每组只能有一个写入者。自 v2.6.0 起，底层 Raft 日志引擎抽象为可插拔零开销 `WalBackend` / `WalBatch` 边界（隔离 `raft-engine 0.4` 线程本地块缓存并封装同步 panic 永久围栏），且 `sync::Lane` 引入自适应 `fsync` EWMA 合批调度；同时正式退役过时的 `disk/exact.rs` 与 `driver/overlap.rs`。先同步写入日志、HardState 和必要的快照，再发送依赖持久化的回包，依次应用 Ready 与 LightReady。空记录、成员变更与业务命令都推进实际应用位置。未确认结果需要按请求身份查询。掉盘和校验错误会隔离副本，禁止截去损坏尾部后自行参选。快照和旧日志回收在同一批次完成，状态机可因备份仍需旧日志而拒绝检查点。自 v2.5.0 起，Data Raft 日志引擎默认开启 `prefill_for_recycle`（回收池上限 160 MiB、128 MiB 触发回收，可通过 `SIMPLEDB_RAFT_PREFILL_WAL=0` 关闭），减少写入热路径上的文件系统块分配抖动；Meta Raft 仍保持按需分配。自 v2.5.1 起，Raft Engine 默认启用 2 KiB WAL 批量压缩（`batch_compression_threshold`），并支持多 Data WAL 通道分片与 Balanced 模式错峰 L0 MemTable 冻结（各数据组按 `86%–114%` 错开阈值），进一步降低磁盘写入放大与刷盘毛刺。

在 OrbStack 的 Ubuntu 中运行 `cargo test --locked -p simpledb-consensus`。三进程用例从独立目录启动，强杀 Leader 后向余下两票写入，截断日志，验证旧节点安装快照，并强杀整组三进程后核对前缀。其余用例覆盖投票成员替换、重复及迟到的追加消息、仅提交的 Ready、丢失多数、应用失败和刷盘失败。该测试使用小型确定性状态机，物理断电与跨机房延迟需另测。

## 编译、引导与原盘重启

在 OrbStack Ubuntu 中执行以下命令，编译统一的 `simpledb` 二进制（同时支持单机与原生 Multi-Raft，零 etcd 依赖）：

```sh
cargo build --locked -p simpledb-bin --bin simpledb
cargo tree --locked -p simpledb-bin -e normal
```

各节点使用同一份清单、同一份独立生成的二进制 peer 密钥和各自的持久目录。示例中 `$NODE` 分别取 1、2、3，`$STORE` 是本节点私有的绝对路径。仓库中的示例 UUID 仅用于一次性回环测试。

```sh
simpledb server --file "$SPEC" --node-id "$NODE" --store "$STORE" --peer-key "$KEY" --bootstrap
simpledb cluster native-status --file "$SPEC" --node-id "$NODE" --peer-key "$KEY"
```

首次建群显式指定 `--bootstrap`。原盘重启去掉此参数。初始化期间可用相同清单续做。进程独占持久目录，`store.json` 绑定清单摘要、节点、卷和已经建立的组。禁止复制目录克隆投票权。发现错卷、日志缺失或集群身份不匹配时，保留故障卷并检查其余副本。状态接口显示真实选举和应用进度，内部 `/live` 只说明本机监听器可响应。`meta_initialized` 是本地观测，非 M 节点通过内部 RPC 和 Leader 的 ReadIndex 查询目录。

回环环境可使用 HTTP。其他内部地址必须全部使用 HTTPS，并在两个命令上附加 `--peer-tls /run/secrets/peer.json`。该文件包含 `cert_path`、`key_path`、`client_ca_path`，分别指向节点证书、私钥和 CA 的 PEM 文件。证书需支持双向 TLS，并匹配清单中的服务地址。需要单独指定监听地址时使用 `--internal-bind`。

## 数据组与恢复边界

**处理日志 I/O 错误。** 同一节点的多个 D 共用一套 Raft 日志，M 使用独立日志。若刷盘返回错误，或 Raft Engine 在同步时触发 panic，日志队列会拒绝当前批次、已排队批次和后续追加。共享该日志的本地副本全部停止服务。`groups[].fault` 与 `data_sync.failures` 用于排查。底层 panic 钩子仍可能打印堆栈。M 与其它节点按各自日志的实际状态工作，单个 Server 进程仍可响应探针。

先核对设备和可用容量，保留原卷。即使空间恢复，已隔离的日志也不能在本进程内自动恢复写入。按组检查其余多数派，逐台原盘重启并核对应用、配置和追平位置。日志损坏时停止原盘恢复并按补副本流程处理。客户端超时的请求按原身份查证，禁止把重启当作提交或回滚证据。

每个 D 使用 M 已确认的初始布局建群。已经绑盘的 D 可以不经 M 重新授权而恢复自己的日志和心跳。`cluster native-status` 的 `groups` 列出各组实际任期、Leader、稳定位置、提交和应用位置。`streams` 的 `lsn` 是业务写序号，`visible_lsn` 是已对读视图发布的位置，`protected_lsn` 是已获恢复证明的位置。持久化队列不返回 SQL 成功。

内部单批写入核对组、任期、租户、路由、Schema、轮次、时间戳和预期序号，重试保留原请求身份及输入。状态机复用 LSM 读路径。只有已提交的数据进入应用，Strict 的待发布变更单独留存。刷表先由 D 冻结同一段 MemTable，Leader 在事件循环外登记引用、上传和读回校验，再由全组按父版本安装 Manifest。检查点使用 Manifest 的完整编码，保存去重、MVCC 尾部和未刷表内容。未覆盖的日志会阻止截断。接收快照时先验证对象及摘要，完成后再切换状态。M 对每个对象版本串行处理 Pin、释放、撤销、各副本排空证明和删除许可，许可一经提交就不能再次引用同名文件。

`cargo test --locked -p simpledb-server --test native_cluster` 验证四个融合实例的远程目录和 D 访问、独立切主、原请求查证、重试去重、未覆盖日志保护和原盘恢复。`cargo test --locked -p simpledb-storage --lib engine::native::` 验证不同可见性、刷表和损坏快照拒绝。

## 首个 S3 恢复点

`dr.root` 下使用 `OWNER` 固定集群、代际、清单摘要、模式和首次建群产生的随机标识。仅可在未被占用的独立前缀首次创建。使用 `AWS_ENDPOINT_URL`、`AWS_REGION` 和运行环境的 S3 凭据，禁止将密钥放入清单。`HEAD` 是唯一的恢复入口。每次更新保留前一版本摘要，使用 ETag 作条件令牌，提交后回读确认。M 任期授权发布者，换任先保留原业务截点和预留上界，旧授权不能再替换根。预留时间戳或 ID 时不增加业务清单序号。

首次需要 M 和各 D 的三个初始投票者都已应用初始化。M 决定就绪，D 记录决定。发布者并行准备各组基线，上传不可变清单及内容摘要，发布包含第一段预留范围的根。没有根、身份冲突、S3 忽略条件替换或无法重新验证基线时，禁止首次对外放流。原盘重启和普通切主无需重新等待全部初始投票者。

```sh
simpledb cluster verify-native-base --file "$SPEC"
```

这个命令从清单和 S3 在隔离状态机加载基线，验证摘要、完整组集合、空库激活决定和各组 LS 序号。它不会切换代际、改写对象或启动监听器。增量链与整簇恢复需走相应的重放和换代流程。

### 发布器单项验证

使用独立测试桶和 `SIMPLEDB_TEST_S3=s3://bucket/private-test-prefix` 运行以下命令。测试会在随机子前缀制造损坏对象，禁止传入业务桶。

```sh
cargo test --locked -p simpledb-storage --lib backup::tests::s3 -- --ignored --nocapture
cargo test --locked -p simpledb-server --test native_cluster s3_base -- --ignored
```

OrbStack 中的一组本机 MinIO 模拟试验使用 4 组、每批 64 条逻辑记录，每组每条 256 字节，发布时与上界扩展并发。五轮各 20 批，得到 24.9–35.2 批/秒，各轮中位等待 26.6–31.8 ms，样本最大等待 47.6–94.2 ms。每轮只有 20 个样本，P99 落在最大值。测量包括模拟数据生成、对象上传与校验、条件发布和回读。只用于估计发布器开销，不能推算 SQL 吞吐或完整 RPO。

## 时钟、目录和快照保护

`Cluster::snapshot` 在 M 为 Router 运行实例登记保护下界。普通读持有本地 `Snapshot`，整个分片执行和流式发送结束后释放。更早的历史读先持久登记独立读者。每次抬高下界与新增快照使用同一把本地锁，发出的新承诺即使回包丢失也不能撤销。超时不删除失联实例。排空需停止新准入、等待已有读者退出、提交 M 排空证明并在所有 D 持久围栏。无法取得证明时保留保护。

M Leader 关批后取 ReadIndex。窗口只在同一进程、任期、最新预留和代际内使用，换主跳过完整旧窗口。基准路径 `Demand.logged` 每批写 M。正常路径为首次分配、扩窗和 ID 分配写 M。S3 中的排他上界覆盖 M 和 D，提前五分钟或剩余 65,536 个 ID 时尝试续订。D 把预存读下界限制在仍允许一个奇数提交和下一个偶数时间戳的范围，换主和装载快照时视为已读。无法满足实际时间要求时拒绝进入提议。

变更由 M 固定受影响的表和组版本，D 提交准备见证，M 决定后 D 持久化终态，最后 M 放行。回滚同样推进版本。`Query::Catalog` 按代际与版本返回全量或连续增量，空过滤结果也携带版本。读取端只在整个批次核验后替换缓存，发生缺口需重建。GC 同时受 10 秒最小保留、配置保留期、读者、备份安全时间与 D 未决锁限制。

### 管理 MVCC 历史版本

通过 [gc-native](../crates/simpledb-server/src/native/gc.rs) 预览或提交**包含端点**的历史水位。使用本代业务返回的时间戳，不能填物理毫秒、组内日志序号或其他代际的 LSN。以下 Bash 示例假设已经选定要保留的历史窗口、候选水位以及本次唯一作业 ID。接入非初始节点时沿用运维命令的 `--contacts` 和 TLS 参数。

```bash
args=(--file "$SPEC" --node-id "$NODE_ID" --peer-key "$PEER_KEY"
      --job-id "$JOB" --retain-seconds "$RETENTION_SECONDS" --through "$TSO")
simpledb cluster gc-native "${args[@]}"
# 确认 generation、目标范围和 eligible 后执行。推进成功不可撤销。
simpledb cluster gc-native "${args[@]}" --apply
```

- 未指定 `--apply` 只查询。`limits.max_through` 是墙钟与已提交发号窗口上界中较小值扣除保留期后，再取全局备份安全时间和最早读者的最小值，最后减一。保留期至少 10 秒。空闲、失联或未完成排空的实例都可能使水位停留。等待健康实例继续读、正常关闭旧事务或走有证明的排空流程，禁止按失联时长清除读者。
- M 在提交时重查条件并阻止新读者越过待决边界。D 检查锁并逐组提交见证。M 取得全部终态，Strict 另待 S3 证明，才返回 `completed`。超时后用原参数重查，必要时原样加 `--apply` 续做。完成后 `witnesses` 应等于 LS 数。用同一作业 ID 改水位或保留期会被拒绝。历史请求 `as_of_lsn ≤ through` 返回不可重试的 HTTP 400，消息包含 `GC watermark`。
- [压实](../crates/simpledb-storage/src/engine/native/compact.rs)在合并时才淘汰已获批准的历史版本。每个用户键留下水位之上的全部版本和水位处或之前的最后一个版本，包含删除标记。主节点先登记新对象、条件上传并校验，再按原输入摘要提交 D 日志切换文件集合。切换期间并发写入的新 L0 不得丢失。新快照校验裁剪边界不超过回收水位及已可见时间。
- 命令不会直接删除 S3 对象，也不后台定时提升历史水位。受保留根、旧读视图或在途快照引用的输入继续保留，容量估算应计入历史对象。不能按对象年龄清理存量 SST。仅凭 S3 恢复后，新代延续已封定水位，旧作业和读者身份失效。演练见 [phase5_gc.py](../crates/simpledb-bin/tests/phase5_gc.py)。

### 三节点准入微测

在本机 OrbStack、MinIO 和同一测试进程内的三个独立 Raft 节点上，运行 `native_cluster s3_windows_protection_schema_and_election -- --ignored --nocapture`。首轮 32 次串行远端发号，逐批写 M 为 1,178 μs/次、32 次提案，窗口路径为 527 μs/次、1 次提案。128 次并发发号合为 13 批，区间无重叠。24 次快照，逐笔登记平均 1,587 μs，实例登记平均 518 μs，单 D 读屏障分别为 383 和 322 μs。M 应用位置增量分别为 48 与 2，包含上一轮读者异步释放等后台工作。这里使用开发构建、同机环回和短窗口，不能外推到跨机 SQL 延迟。

## 事务决定与查询

原生 `TxnRouter` 按写集生成不可变的参与计划。单 LS 在一条日志中应用写入和结果。多 LS 按组持久化预写、锁和重做数据，原 primary 核对事务、代际、组实例、写集摘要、最小提交时间和完整参与集合后决定。准备或完成超时先查原 primary。后台解析器在未决事务到达解析期限时向 primary 提交互斥的中止命令，只有取得持久终态才会解锁。回滚记录会阻止迟到的预写和提交。Meta 只持有目录和 4,096 个稳定的重放桶归属。

Balanced 小事务沿用 `DistributedConfig` 的键数及次级键字节限制。当前选择在 primary 已经同步持久化唯一决定之后异步完成次级，未决项保留到全部次级返回应用位置。这样无法用“全部参与者仍持锁”推导灾备成功。Strict 在预写前选择普通 2PC。内部 `Applied` 可驱动次级，外部结果由 `client_decision` 检查全局清单覆盖。缺证据返回结果未知，未发布写集仍阻止冲突。事务超时后须使用原事务标识或原幂等键查证。

`Replay` 区分租户和请求主体，路径、数据库、事务与请求体进入摘要。结果与业务数据共用提交决定，采用既有过期格式。重新绑定节点不改变归属。

单独更新表统计信息时，自动采样和 `ANALYZE TABLE` 通过默认数据组提交，不推进集群表结构版本。读统计时按快照比较数据组中的值和 M 中的历史记录，兼容原有归档。表结构变更对旧统计的清理仍与 DDL 一起提交。

### 分布式锁、隔离级别与分区 SQL 边界

- **跨节点分布式行锁**：`SELECT ... FOR UPDATE`、`FOR SHARE`、`LOCK IN SHARE MODE`、`NOWAIT` 与 `SKIP LOCKED` 由目标键所属 **Data Raft 组 Leader** 统一协调（`/internal/v1/locks` 统一经 `cluster.net` 内部通道传输：集群密钥 HMAC-SHA256 + 防重放 + 证书指纹钉扎 mTLS，**不暴露**于对外 SQL HTTP 监听器；本机 Leader 走零跳快路径，存在远端协调器时采用远端优先加锁，切主时 `NotLeader` 映射为真实 `node_id` 自动重定向，未匹配分区的键按 fail-closed 报错拒绝）。授权端通过 `LeaderAuthority` 强制执行 `is_serving_leader()`、授权前 `read_index().await` 与授权后 `try_lease_read()`/`read_index()` 校验（失锁即回滚），并以单调 `lock_seq` + 每键序列化屏障防止乱序释放、RAII `RemoteReleaseGuard` 防止取消/DDL 后锁泄漏；租约默认 60 秒（`SIMPLEDB_LOCK_LEASE_TTL_MS`，封顶 300 秒）、后台 `ttl / 3` 自动续租，续租失败或收到 `Fenced` 时立即中止事务并禁止重生部分租约，同时遵循会话/事务级 `innodb_lock_wait_timeout`（默认 5 秒）。`LOCK TABLES` 表锁（已覆盖全部 5 条分区读路径）与 `GET_LOCK()` 命名咨询锁目前仍为当前服务节点/会话局部状态。
- **跨节点逐键冲突基线与隔离语义**：原生提交 `Plan` 可选携带每键冲突基线（`key_baselines`），使 `DataMachine` 按 `ts > key_baseline.unwrap_or(plan.start)` 校验写冲突，从而跨节点正确支持 **`READ COMMITTED`**（按语句观测版本校验）与 **`REPEATABLE READ + FOR UPDATE`**（按显式锁定并刷新的版本校验），避免跨节点误报 `ERR 1020`。`REPEATABLE READ` 下无锁并发修改同一行仍遵循 MVCC 快照隔离首次提交者胜出（`ERR 1020`），不实现 InnoDB 间隙锁（Gap/Next-Key Lock）；`StrictSnapshot` 通过 `STRICT-SNAPSHOT` 汇报与往返设置（不再伪装为 `SERIALIZABLE`），而 **`SERIALIZABLE` 被显式拒绝（`ERR 1235`）**，不会静默降级为快照隔离；交互式事务中途发生死锁（`ERR 1213`）时自动回滚并终止整个事务。
- **分区表能力与 `EXPLAIN DISTRIBUTED`**：原生集群支持 `HASH` / `KEY` / `RANGE`（含 `YEAR()`/`TO_DAYS()`/`UNIX_TIMESTAMP()`）、多列 `RANGE COLUMNS` 与 `LIST` / `LIST COLUMNS` 分区（单表统一上限 `MAX_PARTITIONS = 8192`）、分区表 `AUTO_INCREMENT`、分区同位 `LOCAL` 二级索引（`CREATE INDEX`）、`ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION`、`SHOW CREATE TABLE` 完整保留 `PARTITION BY`、以及并发读写期间的安全 DDL（借助目录快照围栏）。`EXPLAIN DISTRIBUTED` 已在原生 SQL 执行器完整接线，可展示下推、透传或回退计划；对尚不支持下推的复杂分区表只读查询，原生执行器自动在 QoS 内存限额保护下走 `SqlEngine`-over-`Store` 统一回退路径。
- **明确未实现的遗留分区命令**：`CREATE GLOBAL [UNIQUE] INDEX` 与 `SPLIT PARTITION` 在原生 Multi-Raft 集群中未实现（执行将返回 `ERR 1235 Unsupported`）。请改用分区同位 `LOCAL` 二级索引（或在唯一键中包含分区键），并通过 `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` 管理分区生命周期。
- **逻辑导出与 `mysqldump`**：原生 SQL 节点已开放 `/v1/dump/sessions`（支持导出分区表并保留 `PARTITION BY` DDL），通过 `simpledb-mysql-proxy` 可运行 `mysqldump --single-transaction`；全簇灾备与跨代际重建仍以本文所述的 S3 归档链路（`verify-native-base` / `inspect-archive` / `restore-native`）为准。

## Balanced 增量备份与滚动基线

每次关轮都会固定 M 的位置、逻辑时间、目录和全组集合。数据组冻结旧轮次的新操作。协调器先查清所有未决项，再逐组封闭，包括无写入的组。首版选择把完成次级也放在封闭前，减少补充记录的状态数。新轮次可在上一轮上传期间继续使用本地多数派。归档卡住时系统仅保留一个已封闭、待发布的轮次，后续增量留在 Raft 日志中。`dr.interval_ms` 是尝试间隔，不能据此承诺实际 RPO。

- 各副本从已应用前缀读取连续日志，按约 4 MiB 分块压缩，较大单条命令保留完整。块记录前一摘要，组清单绑定上一组清单、组身份、起止位置、轮次和 LSN。仅在所有组见证齐全时替换根。发布位置回写不触发新一轮空备份。
- 写入前检查 `dr.max_unprotected_bytes`、`dr.reserve_disk_bytes` 与内存表容量。超过预算返回繁忙，已进入决定的操作保留完成通道。S3 停顿超出本地容量、刷表或发号余量时，Balanced 也会限流。
- 到达 128 个恢复轮次或累计约 128 MiB 待重放业务数据后尝试滚动。重建器从已发布的全局截点生成新基线，条件发布期间遇到更新的根会放弃本次替换。只有 M 已接受的基线才能用于各副本本地检查点，逐组验证摘要、位置、任期和配置边界，未覆盖的尾部留在原盘。
- `simpledb cluster verify-native-base --file "$SPEC"` 同时支持增量链。它从权威根反向找到最近基线，按顺序加载 M 和所有 D，核对每轮封闭位置、LSN、未决事务、对象长度和校验和，报告 `round`、`safe_ts`、`positions`、`lsns` 和 `replay_bytes`。只做隔离重放，不执行代际切换。

三节点故障测试使用独占 MinIO 子进程。停止 MinIO 后先确认 A，等待全部组封闭，再对另一组写 B。恢复后的首轮只含 A，下一轮含 A 和 B。滚动基线并在各节点截断日志后，追加 C 并整簇原盘重启，随后删除三份测试卷。仅凭 S3 再次重放得到序号 5、轮次 3 和三笔原值。另一次停掉无写入组的所有投票者，两组有新的业务写入但全局根保持不变。测试见 `crates/simpledb-router/tests/native_archive.rs`，暂停进程用例只允许传入专用测试子进程的 `SIMPLEDB_DISPOSABLE_MINIO_PID`。

## 原生 SQL、HTTP 与查证

每个融合进程使用清单中的 `sql` 公布地址。`--sql-bind` 单独设置监听地址。回环测试以外，提供 `--sql-tls` 和 `--auth` 两份 JSON 配置，前者含 `cert_path`、`key_path`，后者设置 `auth_enabled=true` 和独立的 `admin_token`。给业务应用签发租户密钥，管理凭据和进程通信密钥均不交给应用。原生 SQL 监听器只公开允许的路由，不代理旧的 WAL、租约和迁移接口。

`native-status` 的 `sql_ready` 表示已核对首根和各数据组的激活状态、完成租户初始化并启动 SQL 服务。`GET /v1/health` 用于检查进程，`GET /v1/ready` 另检查 M 的多数派与恢复状态。SQL 读取还要逐组取得读屏障。Meta Leader 与各表的 Leader 可以不同。

1. 在受信 SQL 地址上请求 `GET /v1/identity`，固定响应的 `cluster_uuid` 和 `generation`。每次业务请求均带 `X-DB-Cluster-UUID` 和 `X-DB-Generation`，包含历史查询、事务、流和管理请求。每次先比对响应的两个头，再使用结果。身份缺失、重复或不同均须停止。原生服务在解析业务水位前拒绝旧代请求，返回 `409 GENERATION_MISMATCH`。连接到新代由应用显式发起。
2. 普通 SQL 使用 `POST /v1/query`。请求体、租户、权限、时间和内存配额沿用现有服务。`x-db-lsn` 是该代的逻辑读写时间戳，客户端须按完整的 64 位值保存。每组的业务 LSN、Raft 位置从诊断接口单独读取。交互式事务、会话和预编译语句须固定发起入口，跨入口可查提交结果，不能重建内存中的未提交写集。
3. `POST /v1/recovery/lookup` 接受 `source`、`scope`、`key`、`digest`。`source` 是原请求的身份对象。使用原租户和主体，验证权限指纹。对 `query`，摘要为紧凑 UTF-8 JSON 数组 `[sql, params, database, async_ddl]` 的 SHA-256 小写十六进制值，默认末项为 `false`。对 `tx_commit`，摘要输入为原事务令牌的 JSON 字符串，包含两端双引号。`found` 返回 `source_lsn` 与修正了提交位置的原结果，`unknown` 表示找不到可查证结果。查证不补写、不解析锁、不重新执行 SQL，也不改变当前会话水位。

每个请求固定同一版 M 目录和读时间戳。参与组通过 ReadIndex 并持久化读下界后，追平屏障的本地副本可执行点查和分页。非本地数据按相同快照读取。分布式算子以同一租户的凭据上下文、物理 Schema、表版本和配额执行 CellTask。流式生产任务和 HTTP 响应各自保留快照，退出时释放。DDL 涉及行回填或删除时，每组在自己的日志和快照中保留重做数据，M 只记录分组摘要和唯一决定。未准备齐不能提交。协调器失联后其他进程可完成已有决定，缺少重做数据时须由 M 确定回滚。单组 DDL 行变更编码上限为 16 MiB，超过后在建立任务之前拒绝。历史读按对应时刻的分区定义路由。

在 OrbStack 内向 `SIMPLEDB_TEST_S3` 指定独立的空测试前缀，使用当前环境的 S3 凭据和端点。执行以下三进程回归。测试会停止及重启自建的进程，在临时目录保留日志。

```sh
python3 crates/simpledb-bin/tests/native_cluster.py "$CARGO_TARGET_DIR/debug/simpledb"
```

该用例覆盖身份冲突、预编译和 NDJSON、跨 LS 事务、历史读、DDL、幂等、查证、换主和撤销密钥。设置 `SIMPLEDB_TEST_MODE=strict` 可复跑 Strict 模式。当数据组和目录组的主节点不同时，测试在停掉数据组主节点后只发一次建表，核对提交回执和原节点重启后的可见性。故障注入用例 `s3_schema_redo_requires_every_participant_and_survives_coordinator_exit` 另验证错误重做摘要、缺一组时回滚，以及协调器退出后继续提交。

DDL 协调者已登记变更但没有收到完整确认时，会按原作业 ID 查询目录决定，查证时限沿用 Raft 请求配置，默认 5 秒。这个时限只覆盖补查阶段。协调者不会再次执行 SQL。只有目录已公开最终决定、Strict 所需的 S3 证明也已齐备，才能确认成功。若收到 HTTP 503、错误码 `1180` 和 `X-SimpleDB-Outcome: unknown`，请保留响应头 `X-SimpleDB-Tx-Id`，用 `GET /v1/tx/status/{tx_id}` 查证。错误消息里的内部作业 ID 不能替代事务 ID。一次 `not_found` 也不能证明回滚。

在全新目录和独占对象前缀上加 `--work "$VOLUMES" --sf1 "$RESULTS"`，使用已安装 DuckDB 1.4.3 的 Python。程序先生成 SF1 参考答案，再装载、核对输入、执行三轮未改写的 22 条 SQL，并按顺序逐值比较。`--loaded` 只适用于保留原卷、同一集群清单和 S3 数据的已装载环境。新结果目录需包含原始 DuckDB 库和参考 JSON，不能覆盖旧的 `runs.jsonl`。

### TPC-H SF1 正确性核验

2026-12-18 UTC，OrbStack Ubuntu ARM64 内三个独立进程、三份卷、三个 LS 和单独的 MinIO。每进程限制 4 核、6 GiB、无交换。保留 30 秒、单查询 64 MiB、租户 256 MiB 和同步写。设备、网络和宿主机共享。独立基准回归脚本见 [native_tpch.py](../crates/simpledb-bin/tests/native_tpch.py)。

- 装载曾有一批结果未知。整簇原盘恢复后逐值核对已装载尾部并补齐空缺，再继续装载。测试前后八表计数、主键首列最小值、最大值及总和一致，共 8,661,245 行。
- 最初 Q3 触及配额。物理行键与估算键空间不一致，且跨表 SST 的首尾键让每组约 50 万行的 orders 被估算成约 250 万。估算和并行分段改为使用真实行键，内连接选择构建侧时计入精确运行时过滤。局部构建超过查询预算时丢弃整个尝试并走有界分页，独立租户限额错误继续上报。
- 修复后从节点一顺序执行一轮，22/22 与 DuckDB 1.4.3 原始 SQL 结果逐值、逐序一致。整数和定点精确比较，浮点误差不超过 `max(1e-6, |参考值| × 1e-9)`。完整 HTTP 时间合计 73.900 秒，三个 cgroup 均无 OOM kill。下表单位为秒。本轮只验证正确性，性能比较另按联合验收口径进行。

| 查询 | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 | Q7 | Q8 | Q9 | Q10 | Q11 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 时间 | 0.606 | 1.941 | 2.251 | 11.091 | 1.556 | 0.697 | 3.748 | 1.721 | 3.525 | 15.164 | 0.398 |

| 查询 | Q12 | Q13 | Q14 | Q15 | Q16 | Q17 | Q18 | Q19 | Q20 | Q21 | Q22 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 时间 | 1.993 | 1.037 | 8.953 | 8.579 | 0.792 | 1.095 | 1.802 | 1.075 | 1.525 | 1.923 | 2.429 |

## 客户端身份绑定与查证

通过受信 HTTP 入口发现 `GET /v1/identity`。业务请求及响应绑定 `X-DB-Cluster-UUID` 和 `X-DB-Generation`。单机 SDK 构造方式保持不变，原生集群显式使用下列入口。

| 客户端 | 新建原生会话 | 查证方法 |
| --- | --- | --- |
| Rust | `SimpleDbClient::builder(url).build_native().await?` | `lookup_receipt` |
| Go | `NewNativeClient(ctx, cfg)` | `LookupReceipt` |
| Java | `SimpleDbClient.nativeClient(opts)` | `lookupReceipt` |
| Python | `SimpleDbClient.native(url)` | `lookup_receipt` |
| TypeScript | `await SimpleDbClient.native({ url })` | `lookupReceipt` |
| CLI | `simpledb-cli exec --native --url "$URL" 'SELECT 1'` | 保留错误中的来源身份和键，使用 SDK 或 HTTP 查证 |
| Studio | 打开 `/ui/` 后自动发现 | 停用页保留待查证的请求键。记录后点「重新连接」 |

1. 同代切主可用原请求键重试。换代、响应身份缺失或不一致时立即停用绑定，丢弃迟到响应，停止流式输出和事务重试。显式创建新客户端，再认证并重新建立事务。旧连接的派生会话也已失效。编辑器可保留 SQL 文本，重连不会自动执行。
2. 应用在提交前记录来源身份、租户、原主体、请求键、作用域和请求摘要。新会话用**新代请求头**及原主体凭据发送 `POST /v1/recovery/lookup`，正文为 `{"source":{"cluster_uuid":"…","generation":1},"scope":"tx_commit","key":"…","digest":"…"}`。`digest` 为服务端规范请求的 UTF-8 紧凑 JSON 的 SHA-256 十六进制串。`tx_commit` 使用带 JSON 引号的原事务 ID，普通 `query` 使用 `[sql,params,database,async_ddl]`，可参考 [HTTP 测试](../crates/simpledb-bin/tests/native_cluster.py)。
3. `found` 带有 `source_lsn` 与原结果，不推进新水位。`unknown` 必须核账，禁止据此自动补写。摘要不符拒绝。整簇恢复与跨代查证的完整演练见下文「整簇恢复与计划退役」。

**换代测试**　从项目根目录运行 `python3 sdks/native_contract.py cargo test -p simpledb-sdk --test native_generation -- --ignored`。再用 `SIMPLEDB_TEST_RETRY=1` 复测。两种场景先检查同代 503 后重试键相同，再分别测试显式 409 和重试前发现新代。测试端点让旧查询在新客户端连接后才完成，同时检查旧流、事务回滚、结果查证和超过 2⁵³ 的水位。五套 SDK 均通过两种场景。Chrome 测试用两套独立三进程实例切换同一入口，临时代理注入提交 409 时，页面展示的待查证键与原始请求一致。

## Strict 的发布门槛与排障

在全新集群清单中设 `dr.mode=strict`。所有组沿用同步多数派刷盘。1PC 先内部应用，跨组事务使用普通 2PC，primary 不等对象存储即可驱动次级。已应用的私有变更继续占用冲突键和容量。`native-status` 的 `pending_writes`、`oldest_pending_ms`、`prewrite_bytes` 和 `staged_ddl_bytes` 供内部运维诊断，不能作为客户端提交证明。

- M Leader 合并各组未发布的连续前缀。每组每次最多检查 4,096 个事件。任一参与者缺少终态或 primary 缺少完成记录，所有相关组都截到该决定之前，反复检查其他受影响事务。可以只保留预写，清单逐笔记录这些未决项，重放时与实际锁和重做数据核对。
- 快速发布沿用已封闭的目录、轮次和 `safe_ts`。新增块并行上传，条件替换同一个 `HEAD`。前次更新成功且回包丢失时，先验证并收编唯一直接后继。M 接受根、各 D 安装覆盖证明，才能展示相应结果。每 128 批、目录变更或显式排空会触发全组封闭，再推进全局时间。只重放最近基线会漏掉已确认事务。
- S3 暂停时，强读、流式读取、查证和重试不能穿过快照内未发布写入。更早且已受保护的历史快照仍可读。DDL 和管理变更还要覆盖 M 决定与全组见证。超时并返回 `1180` 时保留原键查证，切勿换键重新提交。没有自动回退到 Balanced 的路径。

在仅供测试的 MinIO 上运行 `python3 crates/simpledb-bin/tests/native_strict.py "$BINARY"`。设置独立的 `SIMPLEDB_TEST_S3` 和 `SIMPLEDB_DISPOSABLE_MINIO_PID`，脚本会向该 MinIO 发送暂停和恢复信号。三进程实测中，S3 暂停时三个 D 均已应用，只有旧快照能返回原值。恢复后原键重试与查证返回同一水位。暂停期间强杀 M 发布者，余下两台换主后原键仍只更新一次。另验证了管理目录隔离、提交超时和仅从 S3 重放未决预写与独立事务。此处验证的是重放与可见性，整簇换代另行验收。

## 流水线和负载核账

每个数据组最多排队 128 个请求，按编码体积另限 32 MiB。每次验证至多 16 个互不冲突的请求，按顺序提交多条日志，逐条返回真实应用结果。同键冲突跨批重新验证；单行热点 `AtomicUpdate` 支持波内折叠并保持双在途推测流水线，同分片批量插入可打包为 `FastBatchWave` 单条 Raft 日志，并通过单锁 SST 范围裁剪（`any_live_key_exists`）快速校验单调主键不重复。无法确认提议结果时，后续验证先等待同任期屏障。写波合批会感知底层 `sync::Lane` 的刷盘状态：磁盘空闲时立即下发，磁盘正在 `fdatasync` 时继续聚合并在落盘完成微秒级唤醒。分区表的非唯一 `LOCAL` B-Tree 二级索引按尾部主键与基表行同位路由到同一数据组，批量写入与更新均走单分片 1PC 且 Range 分区精确等值扫描支持单分片短路。Leader 持有有效多数派租约且仅本地 apply 短暂落后时，线性化点查直接等待本地应用通知，无需退回跨节点 ReadIndex RTT；点查在遇到极短验证窗口时会微重试避让以保持无锁并发。Balanced 模式下异步 2PC 的后台 `Decide`、`Resolve` 与 `Complete` 步骤均采用合批提交并消除重复 `Plan::digest` 计算，在稳定写入负载下自适应合并增量 S3 切点（Strict 模式保持逐批即时发布语义）。客户端还可通过 `GET /v1/topology/routes` 获取分区与 Leader 路由提示（`simpledb-mysql-proxy` 默认启用）。批量 ReadIndex 只覆盖发起多数派确认前已经加入的请求。点查在其他键存在未决写时可使用单键证明，范围读取仍需整组证明。跨组只在同一个刷盘通道合并同步请求。M 与 D 不共用队列，刷盘失败不会提前返回成功。

在原生 Multi-Raft 集群中，自 v2.5.6 起加固了核心安全与共识边界：`DataMachine` 写入强校验 `extract_tenant_id(k) == Some(tenant)` 阻断非租户命名空间写入；Raft 防重放缓存改为按发送方隔离配额与本地单调锚定水位（NTP 回拨安全）；多节点 JSON 倒排索引 `PathId` 通过共享 `jpath_seq/<tbl>/<idx>` MVCC 串行分配；Native `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` 与多表原子 `RENAME TABLE` 完整维护 `GlobalTableMeta` 与 `PartitionSpec`。

自 v2.6.0 起，原生 Multi-Raft 集群进一步完成通用化与能力补齐：
- **Meta `security_epoch` 租约与两阶段推送失效**：在保持跨节点密钥吊销、租户停用与 RBAC 变更即时生效的前提下，为 Auth/OIDC 流量、全部租户与非 Meta 节点解锁 0-RTT `allow_lazy` 快照/目录读取。
- **单分片 `Mode::Strict` `FastWriteOp` 与 O(1) 桶标记回执**：在严格保持 S3 恢复证明语义下放开 Strict 模式单分片快速写入；交易回执升级为 O(1) 桶标记 UUIDv4 路由，无序 `LIMIT` 扫描改为几何步长波次。
- **同位本地 `UNIQUE` B-Tree 与 JSON 倒排索引**：覆盖分区键的本地 `UNIQUE` B-Tree 索引与 JSON `Inverted` 索引与基表行同分片路由，并为含索引业务表解锁 `FastWrite` / `FastBatchInsert` 与原始字节级 `patch_encoded_row`。
- **原生多租户删除与跨分片空间回收**：`DELETE /v1/admin/tenants/{slug}`（禁止删除内置 `default` 租户）现已完整支持原生 Multi-Raft 集群，自动执行全簇 `FenceTenant` 围栏与 2PC 收尾、Meta 原子目录清理（`Catalog::purge_tenant`）与 `security_epoch` 推进、全 Data Raft 组确定性 `Action::DropTenant` 复制（Strict 模式等待 S3 保护证明）以及 Compaction 物理空间回收。

`SIMPLEDB_NATIVE_OPTIMIZATIONS` 控制原生读写路径的流水线优化开关。未设置该环境变量时默认启用 10 个生产稳定开关（`Optimizations::STABLE_FLAGS`：`conditional,guarded,prepare,double,point,ready,lazy_refresh,seal_notify,read_reply,point_queue`）；实验开关（`Optimizations::EXPERIMENTAL_FLAGS`：`preupload,shadow_cut`）默认关闭且显式开启时会打印启动告警；`ready_read_overlap` 与 `overlap_commit_hint` 已于 v2.6.0 正式退役（传入将报错拒绝）。显式设为空串 `SIMPLEDB_NATIVE_OPTIMIZATIONS=""` 可关闭全部优化。集群内各节点应使用相同构建和开关。依赖约束：`guarded` 依赖 `conditional`，`double` 依赖 `prepare`，`point_queue` 依赖 `point`。`read_reply` 仅改变带上下文的读心跳应答传输，保持 Safe ReadIndex。回退到默认推荐配置时取消设置该变量，或设为空串关闭全部开关并逐节点重启，等副本重新就绪再继续。`trace` 会写额外诊断日志，吞吐对照请关闭它。

`SIMPLEDB_NATIVE_BASELINE` 可选逗号分隔的对照项。`write` 使用单批，`read` 使用逐次 ReadIndex，`sync` 独立刷盘，`clock` 逐次记录发号，`reader` 逐读登记，`round` 单独取得轮次，`strict` 取最小可发布闭包，`2pc` 关闭 Async Commit。`broadcast` 立即广播数据组的提交位置，`immediate` 关闭持续写入时的短暂收批等待，`separate_point` 将首个点查与单键读屏障拆开。默认均不设置。在相同流量下比较 Balanced 和 Strict 时，两边先固定 `2pc`。

```sh
SIMPLEDB_NATIVE_BASELINE=2pc python3 crates/simpledb-bin/tests/native_bench.py "$BINARY" \
  --mode balanced --nodes 3 --groups 12 --partitions 12 --output "$NEW_DIR" \
  --rows 12000 --clients 16 --cross-every 5 --receipts --require-all \
  --windows 'write:0:#160,mixed:0:#256,read:0:#240'
```

- 每次使用新输出目录和专用对象前缀。窗口按操作、每秒供给量、秒数指定。零速率为闭环，`#` 后接固定请求数。默认 100 万行，闭环和定速各三窗。结果包含从计划时刻起算的 100 ms 准时率、漏发、失败、未知、分组负载、物理刷盘次数和排空时间。`metrics.jsonl` 记录节点和组的连续采样。`ledger-check.json` 记录全部节点原盘重启后按分区逐行核账的结果。`--receipts` 还校验每笔回执，`--require-all` 要求已发请求全部成功且每个 LS 都恢复出本轮写入。定速漏发需另查 `unsent`。
- `native_cluster.py` 的 SF1 模式同样接受 `--nodes`、`--groups` 和 `--partitions`。加 `--audit` 会在查询前后逐个核对实际键范围、行数、主键分量总和以及主键组合摘要，对照 DuckDB 和真实 LS 放置，结果写入 `before-buckets.json`、`after-buckets.json`。小表分区数受实际键空间限制。

### 短窗流水线核账

2026-12-18 UTC，在上文同规格的 OrbStack 三进程共享盘上分别新建八套集群。按上述固定请求数运行，单批对照设置 `2pc,write,read,sync`。三列吞吐依次是纯写、混合、纯读，单位为成功请求/秒。最后一列是优化组在三个窗口内所有 D 副本合计的刷盘请求数和实际同步次数。

| 模式 | LS | 单批写 / 混合 / 读 | 流水线写 / 混合 / 读 | 请求 / 同步 |
| --- | ---: | ---: | ---: | ---: |
| Balanced | 3 | 16.77 / 69.03 / 5456 | 30.49 / 114.65 / 5351 | 5650 / 4614 |
| Strict | 3 | 26.80 / 61.73 / 6484 | 37.06 / 82.80 / 7636 | 7254 / 6131 |
| Balanced | 12 | 41.71 / 85.86 / 6452 | 168.49 / 320.62 / 6346 | 12631 / 4146 |
| Strict | 12 | 23.99 / 40.67 / 5530 | 115.87 / 230.27 / 6611 | 14111 / 5724 |

八套共 5,248 个请求，漏发、失败和未知均为零。原盘重启后核对 2,304 笔写入回执、2,784 行，每套 60 笔跨组写，所有 LS 都有实际写入。缺失、意外行、部分事务、拒绝后落库均为零。另测了 3 节点 12 组 24 分区、4 和 5 节点 12 组 12 分区的负载分布。单个短窗的读耗时仅数十毫秒，写尾延迟受同盘竞争影响很大。这里检验核账和合并效果，不能据此判定持续负载预算已经达标。

同一发布构建另在三个节点、12 个 LS、12 个目标分区下完成一次 SF1 正确性复测。八表 8,661,245 行，单个 LS 实际分到 720,853 至 722,584 行。查询前后所有分区摘要相同。22/22 原始 SQL 顺序、行数与值均符合 DuckDB 参考答案，整套 HTTP 用时 54.833 秒，三个 cgroup 的 OOM kill 均为 0。该轮与调试构建及其他演练共享设备，未纳入成对性能对照。

## 整簇恢复与计划退役

**在线集群仍依赖持久卷。** 原盘重启用原来的代际。单台丢盘由成员替换处理。只有原多数派已无法恢复或完成计划退役时，才从归档建立唯一新代际。不接受旧受管集群的数据迁移。

### 操作顺序

1. 计划退役时，先摘除外部流量，再用原集群的一份有效节点凭据执行下列命令。突然全毁跳过本步。`RETIRE_ID` 和后续的 `JOB_ID` 均为非零 UUID。M 把停止发号和封闭最后一轮写在同一条日志里，各 D 排空已决定事务，应用最后一个全局证明。只有 S3 根已标记退役且离线重放通过，命令才输出可核验的退役结果。超时或工具退出可能已生效，保留所有卷，用原 ID 续查。退役不可撤销。

   ```sh
   simpledb cluster retire-native --file "$OLD_FILE" --node-id "$ID" --peer-key "$OLD_KEY" \
     --job-id "$RETIRE_ID" --timeout-secs 180
   ```

2. **在部署和存储权限层隔离源集群。** 阻断旧入口和进程，隔离卷，撤销旧写入、发布及删除权限，单独授权恢复工具读源对象、条件更新源 `HEAD` 及写目标。停止源端对象生命周期清理。此步骤须由能控制原环境的运维方完成。CLI 检查责任方提供的逐项隔离记录，无法独立证明云端访问策略或不可达的旧进程已停。Balanced 在 S3 断联时允许本地多数派继续写入，单靠改写 S3 根无法隔离这类进程。

3. 仅凭对象地址和凭据检查归档。来源清单已保存在源前缀的 `CLUSTER.json`，内容由 `OWNER` 与 `HEAD` 绑定，无需原节点地址。检查 `source` 下的身份、TSO 与 ID 预留、各组位置，记录 `manifest`。`safe_ts` 是最近完整轮次，Strict 还须读取其后的已保护增量。缺段、摘要损坏、事务决定不一致会中止。Balanced 的 `possible_unarchived_tail` 提示可能存在未归档尾部，精确丢失笔数需来自外部应答记录。

   ```sh
   simpledb cluster inspect-archive --source "$SOURCE" > recovery-plan.json
   ```

4. 编写新部署清单，沿用原 UUID、模式、LS 名称集合和默认 LS。代际加一，分配新的 `bootstrap_id`、卷身份、部署密钥和独立 S3 前缀。节点和副本放置可以变化。准备与本次作业及源根绑定的 `isolation.json`。下面是尚未隔离时的模板，所有项目均经实际确认才能改为 `true`。

   ```json
   {
     "job_id": "<恢复作业 UUID>",
     "source": {"cluster_uuid": "<原 UUID>", "generation": 1},
     "manifest": "<检查结果中的 SHA-256>",
     "authority": "<隔离责任方和凭证编号>",
     "ingress_disabled": false,
     "writers_disabled": false,
     "publishers_disabled": false,
     "deletes_disabled": false
   }
   ```

5. 执行下面的命令。工具固定最新根的完整版本，包含单独更新的时钟上界。条件封定源代并绑定唯一作业、目标摘要和隔离记录摘要。只允许同一参数组合续做。竞争失败者的候选前缀可能留有所有者标记，不能作为恢复成功的依据。

   ```sh
   simpledb cluster restore-native --source "$SOURCE" --target "$NEW_FILE" \
     --job-id "$JOB_ID" --isolation isolation.json > restore-report.json
   ```

6. 核查报告中的逐 LS、逐表可见键数量与摘要、SST 复制量和未决预写。只有经过封定且列入 Strict 账本、各参与组均无终态的预写才可清除。自 v2.5.2 起，`audit_archive` 显式拒绝任何未结算的 `AsyncOneRtt` 预写，避免 1-RTT 跨分片提交被误判丢弃；自 v2.5.3 起，Balanced 归档通过线性时间的 `AsyncOneRtt` 感知 `strict::select()` 恢复非阻塞增量发布（在未决 `AsyncOneRtt` 预写之前精确截断前缀），并在连续停滞达上限或达到未保护债水位线时自动回退至 64 并发围栏封口（`close_round` + `fence_groups`）完成确定性结算；自 v2.5.4 起，进一步引入 `strict::Journal` 粘性 `Event::Overflow` 屏障（消除 65,536 条标记溢出静默丢洞）与按分片跟踪的 `stalled_since` / `pending_cut` 调度（避免活跃分片饿死停滞分片的 5s 回退与切分请求）。新的初始镜像保留业务 MVCC、目录、幂等结果和桶映射。成员、Raft 位置、读者保护、调度状态及删除许可重新建立。每个对象都复制到新前缀并验算。最后发布 `RESTORE`，该文件只对指定部署清单有效。

7. 使用新密钥和空卷按建群流程启动目标。每个初始投票副本把专属镜像、配置和 HardState 作为同一次同步写落盘。目标确认三票初始化，在 S3 发布并独立重放新基线后开放 SQL。重新执行 `inspect-archive` 校验目标前缀，再切流并让客户端显式新建会话。保留源代审计材料。丢失回执只能用原主体和原摘要查证，禁止重放猜测性的补写。

### 复现演练

在 OrbStack 的独立测试前缀与专用 MinIO 上设置 `SIMPLEDB_TEST_S3`、`SIMPLEDB_DISPOSABLE_MINIO_PID`。使用 Rust、Go、JDK 17 以上和能直接运行 TypeScript 的 Node.js。下列程序会暂停该 MinIO，强杀自己启动的节点并移除其临时卷。省略 `--clients` 时只运行 Python SDK 和 HTTP 检查。

```sh
python3 sdks/prepare_native_restore.py "$CLIENT_TEST_DIR"
python3 crates/simpledb-bin/tests/native_restore.py "$BINARY" --clients "$CLIENT_TEST_DIR"
```

### 整簇恢复与退役演练记录

2026-12-18 UTC，OrbStack Ubuntu 内三个原生节点、三个 LS、独占测试 MinIO。下表从源进程结束后计到三个新节点全部接受 SQL，包含负例检查、竞争和幂等重试。测试数据只有三行业务记录和跨组事务，耗时不能外推到生产数据量。

| 模式 | 事件 | 已确认丢失 | 未确认且查证未知 | 恢复秒数 |
| --- | --- | ---: | ---: | ---: |
| Balanced | 断开 S3 后全毁 | 1 | 0 | 6.155 |
| Strict | 断开 S3 后全毁 | 0 | 1 | 6.596 |
| Balanced | 计划退役 | 0 | 0 | 6.825 |
| Strict | 计划退役 | 0 | 0 | 7.371 |

- 断开前两笔已确认写入和历史版本均可恢复。断开后同一条跨组更新在 Balanced 收到成功，在 Strict 仅内部应用。测试强杀源端并移除自有卷、旧清单与通信密钥，再仅凭归档和新部署参数恢复。恢复竞争每次只有一个作业成功，原作业重试产生相同报告。
- 两种计划退役均在 S3 暂停时拿不到凭证。恢复后中止管理工具，同一个作业 ID 续查成功。所有四种场景中，五套 SDK 均拒绝旧绑定写入，新建会话查回原始结果且不推进新代水位。新代同名键可独立提交，DDL 和再次冷启动后的状态均核对通过。
- 独立的 SST 演练破坏源对象，确认失败时仍未封定。修复后复制并校验，随后再破坏源 SST，新代仍可读取基线和增量。Strict 中未决定的预写未生效，原键可重新写入。另测了预留上界与封定竞争、旧发布者拒写、错误所有者和归档清单损坏。

## 在线扩缩容

建群清单固定集群身份和初始组 UUID。上线后的成员、运行状态与作业以 M 的提交记录为准。各节点在自己的持久卷保存带校验的 `membership.bin`，用于重启寻址和打开已授权的本地组。**不要修改原清单来扩容，不要复制原盘来创建新副本。** 所有管理操作走内部认证链路。下例使用 Bash，`PEER` 由一台仍在役的节点代为联系集群，远程部署还需提供 `--peer-tls`。

```sh
PEER=(--file "$FILE" --node-id "$SPONSOR" --peer-key "$KEY")
simpledb cluster membership "${PEER[@]}" status
```

从 `directory.fleet.revision` 读取 `REV`。操作号 `JOB` 为本次新生成的 UUID。新节点描述 `MEMBER` 是与建群清单 `nodes` 中单个元素同结构的 JSON 对象，使用新的节点 ID、卷 UUID、主机标识和两个可达地址。初始地址已下线时，在 `PEER` 以及新节点命令中加 `--contacts "$CONTACTS"`，文件为最新节点描述的 JSON 数组。地址只用于发现，不改变投票权。

```sh
simpledb cluster membership "${PEER[@]}" join --job-id "$JOB" --revision "$REV" --member "$MEMBER" --preview
simpledb cluster membership "${PEER[@]}" join --job-id "$JOB" --revision "$REV" --member "$MEMBER"
simpledb server --join --file "$FILE" --node-id "$NEW_NODE" --peer-key "$KEY" --store "$NEW_STORE"
```

注册提交后才在新机器启动最后一条命令。首次加入用空卷，已持有 `store.json` 和有效成员缓存时按原盘重启。新进程先通过 SQL 就绪检查，再逐组承接数据副本。扩容不增加 M 或 D 的稳定票数。作业属于 M，管理客户端退出不影响执行。用同一个操作号和原参数可重查结果，改参复用被拒绝。缓存过期时先查询当前作业和版本。

```sh
simpledb cluster membership "${PEER[@]}" status --job-id "$JOB"
simpledb cluster membership "${PEER[@]}" drain --target "$OLD_NODE" --job-id "$DRAIN" --revision "$LATEST" --preview
simpledb cluster membership "${PEER[@]}" drain --target "$OLD_NODE" --job-id "$DRAIN" --revision "$LATEST"
simpledb cluster membership "${PEER[@]}" status --job-id "$DRAIN"
```

- `DRAIN` 使用另一 UUID，`LATEST` 为执行前重新读取的布局版本。预览列出组、原始和目标 peer、主机、预计字节、AZ 数及目标预留。实际执行重新校验。三个独立主机是硬约束。按整批操作预留，容量估计保守地为每个 D 计入共享日志文件体积、数据、在途写和安全余量。
- `blocked` 是当前 Leader 最近一次探测的等待原因。通过 `job.phase`、`changes`、`completed` 和 `reserved` 区分等待进程、追平、换票和终态。`groups` 中的 `voters`、`learners`、`outgoing` 和 `config_index` 反映本机的真实配置。`epoch` 是业务路由版本，换票不改分区、默认 LS 或幂等桶。
- 排空会摘除入口流量，保留事务收尾。快照、脱离连接的提交和次级处理结束后才封禁旧实例。原卷独占锁重新取得后，后继进程可清理该卷上一次运行的读者登记。M 先禁止旧实例登记，再由所有 D 提交围栏，最后移除保护。单纯失联不会释放读者。
- 取消排空或阻塞中的扩容/维护作业使用 `simpledb cluster membership "${PEER[@]}" cancel --job-id "$JOB" --revision "$CURRENT"`。每次重试前重读版本。进入联合配置前，目标组提交清除 learner 或阻止迟到指令的配置记录。已进入联合配置时先安全完成这一组，已完成组不回滚。自 v2.5.2 起，`Join`（`Joining` 阶段）与 `Maintain`（`Quiescing`/`Offline` 阶段）均支持 `cancel` 解除 `fleet.current` 占位，且 `Drain` 在 `Verifying` 阶段遇到第三副本失联时可通过健康监测自动上报 `Unavailable` 并收敛至 `Degraded`，避免调度队列永久死锁。
- **只在 `job.phase=Completed` 且 `job.stop` 的代际、作业、节点、卷及运行实例均吻合时停机。** 排空末尾重查所有投票副本、实例保护和目标组清空，再回读对象存储的 `HEAD`，核对代际、活动根和接任发布者。M 在记录移除时再次校验同一份授权和提交任期。S3 无法验证时暂停签发，恢复后以同一作业继续。此检查只约束计划移除，Balanced 的普通提交沿用原规则。取消、超时、仅 SQL 未就绪都不能当作停机凭证。保留旧卷供诊断，禁止重用已退役节点或卷的 ID。

### 换票与日志连续性

每个移动使用新的 peer ID。新副本先取 M 确认的不可变基线，向当前组查询基线位置对应的真实历史 ConfState，验证组 UUID、任期、内容摘要和引用，再将绑定、HardState、快照原子同步写盘。历史配置不含新 peer 时不能篡改原配置或直接发给尚未加入的 Raft 节点。迁移期间固定对应组的日志回收位置，追平从基线到当前读屏障的连续后缀。

调度器只允许一个在途换票。目标组 Leader 复查 M 的作业、任期、配置位置、放置和复制进度。必要时先将 Leader 交给保留成员，再显式进入并退出联合配置。最终三份投票副本均须报告新配置、稳定和应用位置。各自快照不得越过已证实的归档，未归档后缀仍可在新配置中取出。M 最后更新稳定路由、写入失效记录并释放预留。离组中的 M 通过现任多数派确认目录，避免因旧日志不再更新而永远等待。

### 在线扩缩容演练记录

在隔离的 MinIO 前缀和 OrbStack Ubuntu 上用原生调试构建运行下列测试。各进程单独持卷，但共享一台宿主机。下表仅用于核对在线操作与事务结果。两种模式注入的故障不同，耗时不能用于性能对比。

```sh
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 12 --replace-seeds --pause-publisher
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 12 --mode strict --failover
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 1
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 1 --mode strict
```

`--pause-publisher` 会暂停并恢复 `SIMPLEDB_DISPOSABLE_MINIO_PID` 指定的**专用临时** MinIO。不得指向共享服务。不注入停顿时省略该开关。每次使用不同的 `SIMPLEDB_TEST_S3` 私有前缀。脚本在启动时输出工作目录，`observations.jsonl` 记录观测到的配置步骤，`ledger.json` 记录完整写入键、请求、LSN 和重试，结束后对整表排序核账并抽查原键回放。

| 模式 | 3 → 4、4 → 5、5 → 4、4 → 3 各步耗时，秒 | 各步完成写入 | 全程确认写入 / 行数 / 因果读 |
|---|---|---|---|
| Balanced | 10.626、7.322、9.926、10.128 | 83、61、97、114 | 373 / 448 / 94 |
| Strict | 12.378、8.648、8.755、13.346 | 33、26、35、33 | 136 / 164 / 34 |

各次移动 9、7、8、10 个组。每个稳态逐台核实 13 组共 39 票，无残留 learner 或联合配置。全程含作业间的写入和两次排空取消。两轮均强杀过首次加入的节点，拒绝并发排空和缩至两台。Strict 在加入时强杀 M Leader，原作业换主续做。Balanced 在 M 移交时暂停发布，`Finalizing` 等待新发布者接管，随后又替换了所有初始节点。仅从 4、6、7 号原盘冷重启成功。两轮均在冷重启后核对相同数据，再计划退役和离线验证归档。另以 N = 5、G = 1 分别验证了两个无副本入口间的建表、写入和因果读。

## 自动补副本

新集群默认对 M 和各 D 开启修复。清单 `scheduling.offline_grace_ms` 默认为 60 000，`scheduling.recovery_bytes_per_sec` 默认为 67 108 864（64 MiB/s，下限 1 MiB/s）。参数属于不可变建群清单。快照和 learner 的增量日志在发送端限流，基线与引用的 SST 在拉取端限流。同一进程共享字节预算。投票心跳和正常多数派写入不等待这份预算。`cluster native-status` 的 `copy.bytes` 是累计计费字节，包含重试，`copy.queued_us` 为各次预订的等待时长之和。

从 `cluster membership … status` 读取 M Leader 的观测。先比对 `health.term`、`health.revision`、`health.sampled_ms` 与当前任期、目录和时间，再看 `degraded` 中每个缺口的 `cause`、`elapsed_ms`、`observations`、`blocked`。`unreachable` 标记探测无响应的进程，`zone_degraded` 单列不足三区的组。`restoring`、`mount_errors`、`groups[].last_ack_ms` 分别表示本机正在装载、最近装载失败和当届 Leader 看到的 Raft 回复距今多久。各字段是观测值，不能拿来直接授权停机。

1. M 约每秒采样。失联和日志故障分别计时，要求至少三次不同采样并达到宽限期。换任、采样中断超过四秒、故障类型变化、进程恢复或近期 Raft 回复会重置计时。正常选举不等宽限期。
2. 原组须有两名保留成员，看到同一任期和 Leader，并有近期复制确认。M 和保留成员交叉探测故障方，读屏障复核任期。还要检查恢复根、当前发布权、主机、AZ、角色、可用字节与磁盘预留。S3 故障或缺少多数派时都不提交新换票。M 优先，单次只预留并修复一个组。
3. 三机失一机时保留两票，不在同机补票。可先注册第四个独立主机，缺票期间的注册不搬动任何组，随后自动修复。强制三区时需补入合格 AZ。已确认丢过日志的卷列入 `fleet.failed_stores`，不能再接收新副本。持原卷返场只能恢复仍然合法的组。禁止用空目录恢复原身份。
4. 修复期间再次失效见 `health.repair_blocker`。尚未进入联合配置时，由原组提交取消围栏，回收预留并选择新目标。若换票实际已提交，则先完成联合配置。退出联合配置后又缺一票，只有 M 再次确认持续故障、两份真实稳定配置和新的读屏障一致时，才允许以 `Degraded` 结束本次尝试，并按新配置另行补票。该结果不计入 `fleet.repairs`，不签发停机证明。失去多数派时等待原票恢复，不能靠超时放行。
5. 成功计数和最后一份成功证据在 `fleet.repairs` 和 `fleet.last_repair`。用 `status --job-id` 复核观测、见证节点、原始和目标 peer、配置位置、预留释放与失效记录。替换副本不会移除整台机器，也不代表它可以直接销毁。

### 自动补副本故障演练

使用 [native_repair.py](../crates/simpledb-bin/tests/native_repair.py) 和一次性 MinIO，每次新建 3 至 5 个进程及独立目录。示例使用 `python3 crates/simpledb-bin/tests/native_repair.py "$BIN" --mode strict --scenario reverify`。仅 `storage` 需要指定专用的 `SIMPLEDB_DISPOSABLE_MINIO_PID`。`default` 运行完整默认宽限期，其余场景使用 4 秒宽限和 2 MiB/s 的恢复预算以缩短演练。SQL 配额和同步提交语义不变。

| 场景 | 核对结果 |
|---|---|
| `lost`、`default`、`return` | 短断联保留全部选票。长期宕机替换 M 与三个 D。M 修复中返场仅替换 M，三份原 D 保持有效 |
| `disk`、`meta` | 丢失 D 日志时保留 M，仅替换 D。原卷正常重启时单独缺 M 日志，拒绝自行重建旧票，保留三个 D 并使用远程 M。显式引导仍拒绝缺失已绑定日志的卷 |
| `spare`、`zone` | 无合格目标时给出具体阻塞原因。两票仍能读写，加入合格主机后补齐 |
| `quorum`、`meta-quorum` | 分别让明确承载目标行的 D 或 M 在补副本中再失一票。检查原配置不变、新写无成功回执、新强读无结果。恢复后按原键查证并冷启核账 |
| `storage` | 专用 MinIO 暂停时无新换票，恢复后完成 |
| `retarget`、`reverify` | 新目标在入联合配置前或刚进入联合配置后中断，分别记录取消或降级，最终在另一台独立主机补齐 |

以上均在 OrbStack Ubuntu 上以真实进程故障和隔离的本机存储目录验证。每轮核对四组的物理票数、旧 peer 失效、原盘冷重启和 SQL 结果。磁盘目录移出用于模拟日志目录丢失，未模拟硬件断电或真实可用区毁损。

## 自动均衡和调度控制

M 在原生集群默认启用三种调度。`repair` 修复缺票，`replica` 调整健康副本和 AZ，`leader` 调整领导权。`cluster membership … status` 的 `directory.fleet.control` 包含持久化开关、冷却截止时间、上次作业和完成计数。用上一节的 `PEER` 参数向任意可达成员查询，每次修改都携带最新版本。

```sh
REV=$(simpledb cluster membership "${PEER[@]}" status | jq -r .directory.fleet.revision)
simpledb cluster membership "${PEER[@]}" pause --kind leader --revision "$REV"
REV=$(simpledb cluster membership "${PEER[@]}" status | jq -r .directory.fleet.revision)
simpledb cluster membership "${PEER[@]}" resume --kind leader --revision "$REV"
```

并发操作导致版本落后时重查。暂停只阻止该类新作业。既有授权仍按真实配置完成，排空、故障选举及其他开关独立。自动搬迁在晋升前失去保留成员时，等宽限期后先清除旧 learner，释放预留，让修复接管。已提交的联合配置只能安全收尾。

### 如何判断需要搬迁

- 每秒采集成员和组状态，以相同实例、目录和任期下的连续差值得到 `health.balance.nodes` 与 `groups`。每次采样都读取进程所属 cgroup 的累计 CPU 时间与配额，未能取得时保留空值。若多个进程共用一个 cgroup，读数包含组内其他进程的消耗。按组显示请求、写入字节、事务请求、排队和应用时间、距提交位置的落后量及两个可接管成员。`requests_per_sec` 包括通过 Leader 租约完成的读取，这些读取不增加多数派读轮次。`leader_gap` 和 `replica_gap` 只计 D。M 的负载始终计入所在节点。
- 按当前组的真投票配置过滤。组内三票必须健康、非联合且完成恢复。采样阶段要求近期心跳、匹配与落后在 64 个日志位置内。执行时要求目标实际稳定、应用位置和 Leader 确认的复制进度均达到本次读屏障。复制目标还要满足角色、主机、AZ、卷身份、磁盘余量与预留要求。
- 先消除容量危险和可修复的 AZ 降级，再比较无数据搬运的转主、复制负荷与副本数。按吞吐和排队估算转移前后的全簇最高负载，第三台未受影响的高负载节点也参与比较。Leader 评分将每秒请求数、每秒写入字节除以 32 KiB 和每秒排队微秒除以 4 000 相加，排队项不超过请求项。节点另加 CPU 千分比的一半。副本比较平均应用开销、写入流量和目标余量。分数用于排序，不能解释成 CPU 利用率或延迟预测。M 不参与按主数转移，持续过载转主还要求 CPU 达到 85%。
- 同负载优先缩小主数和副本数差。若最忙和最闲节点不能直接交换，调度器寻找经过中间主机的可行路径，完成一步后重算。普通数量偏差不搬预计复制时间超过一分钟的大组。`copy_ms` 为估算字节除以限速所得的下限。三区覆盖优先级高于均分，`G < N` 时允许无主入口。
- 清单 `scheduling.stable_ms` 默认 120 000，`cooldown_ms` 默认 600 000，`min_improvement_percent` 默认 15，`transfer_timeout_ms` 默认 10 000。相同组、目标、任期和配置下至少三个连续样本达到稳定窗口才提交，负载动作还需达到改善阈值。不同组独立冷却。共享恢复根探测超过 350 ms 或发布权未就绪会清除候选计时。`health.balance.blocked` 给出观察、冷却、滞后、共享存储或布局受限的原因。
- 转主前刷新 M 授权、组任期和配置位置。发送成功只表示请求已交付。新 Leader 完成新任期的读屏障，且身份与目标相符，M 才增加 `transfers`。超时先清路由提示再复查，结果缺失或选出其他 Leader 计为 `Inconclusive`，进入冷却。新目录只保留仍有效的路由提示。交接中的旧主和未应用本任期日志的新主都返回重定向。仅在所有响应都明确未执行时短暂重试，绝不重放结果未知的写入。

### 自动均衡实测记录

在 OrbStack Ubuntu 中使用 [native_balance.py](../crates/simpledb-bin/tests/native_balance.py) 的独立数据卷和临时 MinIO 验证。演练将稳定窗口和冷却缩短为 1.8 秒与 8 秒，热点场景为 3.2 秒与 12 秒，改善阈值为 10%。其余场景沿用 15%。模拟物理主机及 AZ 标签的进程共享一台机器。下面是功能和短窗口结果，不能外推为独立服务器的容量。

| 场景 | 观测 |
|---|---|
| `--nodes 3 --groups 12 --mode strict` | 12、12、12 份 D 副本不移动，数据 Leader 从 3、6、3 变为 4、4、4，50 笔写和 13 次因果读通过 |
| `--nodes 5 --groups 12` | 从 12、12、12、0、0 调整到 7、7、8、7、7，数据 Leader 为 3、2、3、2、2。14 次复制、8 次成功转主，采样跨度约 106 秒。1 536 笔写共 1 844 行，384 次因果读，客户端重试 0 次。冷重启后逐行核对和原键回查通过 |
| `--nodes 3 --groups 9 --scenario hot` | 同一节点两组点查，0.8 秒突发未触发转主。持续发压后第 7 组从节点 3 转至 1。转主前最后一个最高负载评分为 4 362，转主后有效样本为 2 939、2 907、2 908。8 个客户端合计 36 419 次成功读取，无需重试。切换前后短窗 P99 为 4.945 ms 与 4.942 ms，没有可辨认的尾延迟改善 |
| `--nodes 3 --groups 9 --scenario interrupt` | 在 M 授权后中止目标。复查仍为原任期，计为未完成，投票集不变。暂停过程中完成查证，恢复后继续均衡 |
| `--nodes 4 --groups 6 --mode strict --scenario store` | 专用 MinIO 暂停期间不会发起迁移，恢复后两项最大差各为 1。此场景要求设置 `SIMPLEDB_DISPOSABLE_MINIO_PID` |
| `--nodes 5 --groups 3 --scenario zone` | 补票开关暂停时两票继续写入。恢复修复后，先用独立主机补回两区三票。三区主机返场后分别修复 M 和 3 个 D 的覆盖，跨入口读回全部行 |
| `--nodes 4 --groups 3 --mode strict --scenario preempt` | 均衡中保留成员失联，晋升被阻止。撤销 learner 并释放预留后按真实缺口重新补齐四组。原成员返场逐一核对投票集 |

五节点和热点复测使用每进程 4 CPU、6 GiB 的 cgroup。最初与其他演练同时运行的五节点测试出现过 61 次同键重试，热点窗口 P99 为 14.99 / 16.99 ms。增加交接期准入检查和路由刷新后复测，热点的并行环境和组数也有变化，不能据此把差异全部归因于路由改动。每轮见工作目录 `samples.jsonl`，持续写入另附 `ledger.json`，热点另附 `hot.json`。
