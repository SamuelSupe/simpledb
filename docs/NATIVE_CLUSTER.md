# SimpleDB 原生 Multi-Raft 集群

[第五阶段设计](PHASE5_MULTI_RAFT_DESIGN.md)说明目标协议与放行条件。以下记录各阶段已经接入的入口。旧受管配置仍使用原来的校验命令，不能把旧目录直接挂到新集群。

## 离线检查

```sh
simpledb cluster validate-native --file deploy/native/cluster.example.json
```

[示例清单](../deploy/native/cluster.example.json)使用本地回环地址模拟三个故障域，不能作为生产隔离证明。部署时为每个集群、引导作业及卷生成新的 UUID，指定真实主机标识、节点地址与独立于节点的 S3 前缀。凭据不写入清单。该命令只校验清单并输出规范化摘要及初始组布局，不创建卷、不发布恢复根、不授予成员资格。

建群时按名称排序固定 LS 的组号，Meta 使用组号 1。每组初始放置三个独立主机，第一项可用于优先发起选举，实际 Leader 由 Raft 决定。新增主机不自动获得投票权。默认 `placement=prefer_zone`，需要强制三个已知可用区时设置 `require_three_zones`。`dr.mode` 默认 `balanced`，也可显式设置 `strict`。主机地址、存储身份和角色须通过同一验证。恢复时递增代际，旧会话必须重新连接。

## 共识运行时

`simpledb-consensus` 使用 raft-rs 0.7 和 Raft Engine 0.4。每台节点的 Meta 与 Data 使用独立的 Tokio 运行时、同步日志引擎和发送预算。投票、心跳与 ReadIndex 保留发送并发，快照单独限流。内部请求和响应绑定清单摘要、代际、发送及接收节点、路径和随机请求标识，用集群密钥做 HMAC-SHA256 认证。HMAC 不提供内容保密，跨不可信网络须使用加密链路。认证密钥至少 32 字节，独立于 SQL 凭据。

同一个日志引擎中每组只能有一个写入者。先同步写入日志、HardState 和必要的快照，再发送依赖持久化的回包，依次应用 Ready 与 LightReady。空记录、成员变更与业务命令都推进实际应用位置。未确认结果需要按请求身份查询。掉盘和校验错误会隔离副本，禁止截去损坏尾部后自行参选。快照和旧日志回收在同一批次完成，状态机可因备份仍需旧日志而拒绝检查点。

在 OrbStack 的 Ubuntu 中运行 `cargo test --locked -p simpledb-consensus`。三进程用例从独立目录启动，强杀 Leader 后向余下两票写入，截断日志，验证旧节点安装快照，并强杀整组三进程后核对前缀。其余用例覆盖投票成员替换、重复及迟到的追加消息、仅提交的 Ready、丢失多数、应用失败和刷盘失败。该测试使用小型确定性状态机，物理断电与跨机房延迟需另测。

## 编译、引导与原盘重启

在 OrbStack Ubuntu 中执行以下命令。`--no-default-features` 选择不依赖 etcd 的原生二进制。保留默认构建可运行原有受管命令。两种构建的文件名相同，切换构建时请分开目标目录。

```sh
cargo build --locked -p simpledb-bin --no-default-features --bin simpledb
cargo tree --locked -p simpledb-bin --no-default-features -e normal
```

各节点使用同一份清单、同一份独立生成的二进制 peer 密钥和各自的持久目录。示例中 `$NODE` 分别取 1、2、3，`$STORE` 是本节点私有的绝对路径。仓库中的示例 UUID 仅用于一次性回环测试。

```sh
simpledb server --file "$SPEC" --node-id "$NODE" --store "$STORE" --peer-key "$KEY" --bootstrap
simpledb cluster native-status --file "$SPEC" --node-id "$NODE" --peer-key "$KEY"
```

首次建群显式指定 `--bootstrap`。原盘重启去掉此参数。初始化期间可用相同清单续做。进程独占持久目录，`store.json` 绑定清单摘要、节点、卷和已经建立的组。禁止复制目录克隆投票权。发现错卷、日志缺失或集群身份不匹配时，保留故障卷并检查其余副本。状态接口显示真实选举和应用进度，内部 `/live` 只说明本机监听器可响应。`meta_initialized` 是本地观测，非 M 节点通过内部 RPC 和 Leader 的 ReadIndex 查询目录。

回环环境可使用 HTTP。其他内部地址必须全部使用 HTTPS，并在两个命令上附加 `--peer-tls /run/secrets/peer.json`。该文件包含 `cert_path`、`key_path`、`client_ca_path`，分别指向节点证书、私钥和 CA 的 PEM 文件。证书需支持双向 TLS，并匹配清单中的服务地址。需要单独指定监听地址时使用 `--internal-bind`。

## 数据组与恢复边界

每个 D 使用 M 已确认的初始布局建群。已经绑盘的 D 可以不经 M 重新授权而恢复自己的日志和心跳。`cluster native-status` 的 `groups` 列出各组实际任期、Leader、稳定位置、提交和应用位置。`streams` 的 `lsn` 是业务写序号，`visible_lsn` 是已对读视图发布的位置，`protected_lsn` 是已获恢复证明的位置。持久化队列不返回 SQL 成功。

内部单批写入核对组、任期、租户、路由、Schema、轮次、时间戳和预期序号，重试保留原请求身份及输入。状态机复用 LSM 读路径。只有已提交的数据进入应用，Strict 的待发布变更单独留存。刷表先由 D 冻结同一段 MemTable，Leader 在事件循环外登记引用、上传和读回校验，再由全组按父版本安装 Manifest。检查点使用 Manifest 的完整编码，保存去重、MVCC 尾部和未刷表内容。未覆盖的日志会阻止截断。接收快照时先验证对象及摘要，完成后再切换状态。M 对每个对象版本串行处理 Pin、释放、撤销、各副本排空证明和删除许可，许可一经提交就不能再次引用同名文件。

`cargo test --locked -p simpledb-server --no-default-features --test native_cluster` 验证四个融合实例的远程目录和 D 访问、独立切主、原请求查证、重试去重、未覆盖日志保护和原盘恢复。`cargo test --locked -p simpledb-storage --no-default-features --lib engine::native::` 验证不同可见性、刷表和损坏快照拒绝。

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
cargo test --locked -p simpledb-storage --no-default-features --lib backup::tests::s3 -- --ignored --nocapture
cargo test --locked -p simpledb-server --no-default-features --test native_cluster s3_base -- --ignored
```

OrbStack 中的一组本机 MinIO 模拟试验使用 4 组、每批 64 条逻辑记录，每组每条 256 字节，发布时与上界扩展并发。五轮各 20 批，得到 24.9–35.2 批/秒，各轮中位等待 26.6–31.8 ms，样本最大等待 47.6–94.2 ms。每轮只有 20 个样本，P99 落在最大值。测量包括模拟数据生成、对象上传与校验、条件发布和回读。只用于估计发布器开销，不能推算 SQL 吞吐或完整 RPO。

## 时钟、目录和快照保护

`Cluster::snapshot` 在 M 为 Router 运行实例登记保护下界。普通读持有本地 `Snapshot`，整个分片执行和流式发送结束后释放。更早的历史读先持久登记独立读者。每次抬高下界与新增快照使用同一把本地锁，发出的新承诺即使回包丢失也不能撤销。超时不删除失联实例。排空需停止新准入、等待已有读者退出、提交 M 排空证明并在所有 D 持久围栏。无法取得证明时保留保护。

M Leader 关批后取 ReadIndex。窗口只在同一进程、任期、最新预留和代际内使用，换主跳过完整旧窗口。基准路径 `Demand.logged` 每批写 M。正常路径为首次分配、扩窗和 ID 分配写 M。S3 中的排他上界覆盖 M 和 D，提前五分钟或剩余 65,536 个 ID 时尝试续订。D 把预存读下界限制在仍允许一个奇数提交和下一个偶数时间戳的范围，换主和装载快照时视为已读。无法满足实际时间要求时拒绝进入提议。

变更由 M 固定受影响的表和组版本，D 提交准备见证，M 决定后 D 持久化终态，最后 M 放行。回滚同样推进版本。`Query::Catalog` 按代际与版本返回全量或连续增量，空过滤结果也携带版本。读取端只在整个批次核验后替换缓存，发生缺口需重建。GC 同时受 10 秒最小保留、配置保留期、读者、备份安全时间与 D 未决锁限制。

### 三节点准入微测

在本机 OrbStack、MinIO 和同一测试进程内的三个独立 Raft 节点上，运行 `native_cluster s3_windows_protection_schema_and_election -- --ignored --nocapture`。首轮 32 次串行远端发号，逐批写 M 为 1,178 μs/次、32 次提案，窗口路径为 527 μs/次、1 次提案。128 次并发发号合为 13 批，区间无重叠。24 次快照，逐笔登记平均 1,587 μs，实例登记平均 518 μs，单 D 读屏障分别为 383 和 322 μs。M 应用位置增量分别为 48 与 2，包含上一轮读者异步释放等后台工作。这里使用开发构建、同机环回和短窗口，不能外推到跨机 SQL 延迟。

## 事务决定与查询

原生 `TxnRouter` 按写集生成不可变的参与计划。单 LS 在一条日志中应用写入和结果。多 LS 按组持久化预写、锁和重做数据，原 primary 核对事务、代际、组实例、写集摘要、最小提交时间和完整参与集合后决定。准备或完成超时先查原 primary。后台解析器在未决事务到达解析期限时向 primary 提交互斥的中止命令，只有取得持久终态才会解锁。回滚记录会阻止迟到的预写和提交。Meta 只持有目录和 4,096 个稳定的重放桶归属。

Balanced 小事务沿用 `DistributedConfig` 的键数及次级键字节限制。当前选择在 primary 已经同步持久化唯一决定之后异步完成次级，未决项保留到全部次级返回应用位置。这样无法用“全部参与者仍持锁”推导灾备成功。Strict 在预写前选择普通 2PC。内部 `Applied` 可驱动次级，外部结果由 `client_decision` 检查全局清单覆盖。缺证据返回结果未知，未发布写集仍阻止冲突。事务超时后须使用原事务标识或原幂等键查证。

`Replay` 区分租户和请求主体，路径、数据库、事务与请求体进入摘要。结果与业务数据共用提交决定，采用既有过期格式。重新绑定节点不改变归属。

## Balanced 增量备份与滚动基线

每次关轮都会固定 M 的位置、逻辑时间、目录和全组集合。数据组冻结旧轮次的新操作。协调器先查清所有未决项，再逐组封闭，包括无写入的组。首版选择把完成次级也放在封闭前，减少补充记录的状态数。新轮次可在上一轮上传期间继续使用本地多数派。归档卡住时系统仅保留一个已封闭、待发布的轮次，后续增量留在 Raft 日志中。`dr.interval_ms` 是尝试间隔，不能据此承诺实际 RPO。

- 各副本从已应用前缀读取连续日志，按约 4 MiB 分块压缩，较大单条命令保留完整。块记录前一摘要，组清单绑定上一组清单、组身份、起止位置、轮次和 LSN。仅在所有组见证齐全时替换根。发布位置回写不触发新一轮空备份。
- 写入前检查 `dr.max_unprotected_bytes`、`dr.reserve_disk_bytes` 与内存表容量。超过预算返回繁忙，已进入决定的操作保留完成通道。S3 停顿超出本地容量、刷表或发号余量时，Balanced 也会限流。
- 到达 128 个恢复轮次或累计约 128 MiB 待重放业务数据后尝试滚动。重建器从已发布的全局截点生成新基线，条件发布期间遇到更新的根会放弃本次替换。只有 M 已接受的基线才能用于各副本本地检查点，逐组验证摘要、位置、任期和配置边界，未覆盖的尾部留在原盘。
- `simpledb cluster verify-native-base --file "$SPEC"` 同时支持增量链。它从权威根反向找到最近基线，按顺序加载 M 和所有 D，核对每轮封闭位置、LSN、未决事务、对象长度和校验和，报告 `round`、`safe_ts`、`positions`、`lsns` 和 `replay_bytes`。只做隔离重放，不执行代际切换。

三节点故障测试使用独占 MinIO 子进程。停止 MinIO 后先确认 A，等待全部组封闭，再对另一组写 B。恢复后的首轮只含 A，下一轮含 A 和 B。滚动基线并在各节点截断日志后，追加 C 并整簇原盘重启，随后删除三份测试卷。仅凭 S3 再次重放得到序号 5、轮次 3 和三笔原值。另一次停掉无写入组的所有投票者，两组有新的业务写入但全局根保持不变。测试见 `crates/simpledb-router/tests/native_archive.rs`，暂停进程用例只允许传入专用测试子进程的 `SIMPLEDB_DISPOSABLE_MINIO_PID`。
