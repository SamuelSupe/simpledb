# SimpleDB 2.0 分布式预生产演练

三个 DataNode 交错部署的受管集群使用[专用演练和升级流程](MANAGED_HA_VALIDATION.md)。下文继续覆盖独立 Cell 的分布式事务、DDL 和恢复流程。

[演练脚本](../crates/simpledb-bin/tests/preproduction.py)使用 Python 标准库启动独立进程。每次使用临时目录、动态分配的本机端口和新的 etcd 命名空间。脚本只停止自己启动的子进程，不连接现有数据库。请在隔离的 OrbStack Ubuntu 中从仓库根目录执行，使用同一版 Router 和 Cell，准备 etcd 3.6 可执行文件。`async_commit_drill.py` 还需要可执行的 `haproxy`（已验证 3.0），仅用于本机故障注入。不要用 Python 的 `-O` 选项运行。

```sh
export CARGO_TARGET_DIR="$HOME/simpledb-v20-verify"
export TMPDIR="$CARGO_TARGET_DIR"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
mkdir -p "$CARGO_TARGET_DIR"
cargo build --locked --offline -p simpledb-bin --bin simpledb
bin="$CARGO_TARGET_DIR/debug/simpledb"
etcd="$CARGO_TARGET_DIR/etcd"
test -x "$etcd" || exit 1
drill=crates/simpledb-bin/tests/preproduction.py
# 默认 10 项。加上 --include-timeouts，额外两项会分别等待真实的 30 秒预写超时。
python3 crates/simpledb-bin/tests/async_commit_drill.py --bin "$bin" --include-timeouts
# 两个独立热点场景。每轮都会重建集群、注入进程故障并冷启动对账。
python3 crates/simpledb-bin/tests/hot_async_drill.py --bin "$bin" --workers 64 --groups 12 --seconds 1200 --fault-every 50
for protocol in "" "--classic"; do
  python3 crates/simpledb-bin/tests/hot_replay_drill.py --bin "$bin" --etcd "$etcd" --workers 64 --groups 8 --seconds 600 $protocol
done
python3 "$drill" drill --bin "$bin" --etcd "$etcd"
python3 "$drill" ddl --bin "$bin" --etcd "$etcd"
python3 "$drill" ddl-etcd --bin "$bin" --etcd "$etcd"
python3 "$drill" stress --bin "$bin" --etcd "$etcd" --rows 1048576 --requests 100000 --workers 32
# 独立重建集群并延长负载。默认遇到错误即失败。
python3 "$drill" stress --bin "$bin" --etcd "$etcd" --rows 1048576 --requests 240000 --workers 32
# 另一组在 WAL 明确拒绝后使用原始幂等键重试，单独统计。
python3 "$drill" stress --bin "$bin" --etcd "$etcd" --rows 1048576 --requests 240000 --workers 32 --wal-retries 6
```

测试用服务使用默认日志级别。清除可能干扰本地端口、认证、持久化与日志的自定义环境变量。每个命令成功退出后再判定是否通过。机器资源、构建方式、后台负载、存储和网络均影响耗时。正式容量规划应按目标部署配置单独测量。

## 故障注入及预期结果

| 命令 | 注入方式 | 通过条件 |
|---|---|---|
| `async_commit_drill.py` | 两个 Router 共享一个真实 TSO。分别模拟时钟推进失败与恢复并发、协调者应答前后退出、主锁或次锁节点离线、双 Router 竞争恢复、主次预写或主锁提交的应答丢失。可选暂停主锁或次锁节点直至预写超时 | 主锁决议未知时保留次锁。读者先恢复提交后，迟到的撤销不得改变结果。已应答的转账在返回的提交时间上可同时读到两侧新余额。重启两个数据节点前后，从两台 Router 都应读到对应的完整提交或回滚结果，未决锁清零，后续转账仍走 Async Commit |
| `hot_async_drill.py` | 64 个写线程中 22 个争用同一对账户。两台 Router 交替发起不带幂等键的请求，每笔跨三个 Cell 记借方、贷方和回执。轮流暂停 Cell 4.25 秒、强停并重启 Cell 或 Router | 负载期间确实使用 Async Commit。在线快照分别校验总额、计数和逐组余额。停写后按回执重建每组账户，比较两台 Router 在三个主 Cell 冷启动前后的完整回执，锁和 WAL 队列排空 |
| `hot_replay_drill.py` | 通过两个 Router 同时发送同一幂等键的转账，丢弃首次响应，重启决议 Cell，随后轮换重启主 Cell 六次。传入 `--etcd` 使用三成员 etcd | 默认要求观察到 Async Commit，加 `--classic` 时要求只用经典 2PC。同键请求须得到相同时间戳。按提交时间重建每个在线快照。全部主 Cell 重启后逐键重放，核实原提交时间、影响行数、最终余额和计数 |
| `drill` | 两个 Router、三个主 Cell、三个独立 etcd 进程。通过 etcd 状态接口定位并强杀实际 Leader，随后停止第二个成员。恢复多数派后强杀首个 Router，再逐个重启 etcd 成员。读取 TSO 租约归属，立即在原地址重启当前持有者，再暂停全部 etcd 成员 2.5 秒，期间发起一次显式快照读 | 故障成员持续离线时可以建全局索引并跨多个时钟续租周期执行读取。丢失多数派时写入返回 503，明确拒绝与结果未知的重试标志应不同。恢复后核对余额及同键重放。读时间戳严格递增，重启后余额守恒。暂停期间读取不得提前成功，恢复后原 HTTP 请求须成功 |
| `ddl` | 不启用 etcd。在全局唯一索引回填准备阶段强杀 Router，再强杀并重启默认主 Cell，丢弃进程内登记 | 不发送客户端请求，等待存活 Router 自动清理。重试建索引后校验总数、总和、索引定位、唯一冲突与重新加入的 Router |
| `ddl-etcd` | 开启三节点 etcd。在分区拆分复制期间经第二个 Router 读写，目录提交完成后、客户端收到应答前强杀第一个 Router | 复制时原表可读、无关表可写、迁移目标写入返回 409。等待后台接管，再验证无关表写入、拆分后的四个分区与目标 Cell、分界点两侧的记录、索引和唯一性 |
| `stress` | 48 个 HASH 分区，两个 Router，三个主 Cell，三节点 etcd。每批装载 512 行。并发客户端轮换 Router，独立账户对跨 Cell 转账，随后强杀全部主 Cell，再逐一拉起 | 逐次比对读取结果和重放标志。对账时逐个检查余额、总行数和总和。锁和 WAL 队列排空，超过 30 秒的混合阶段须有 GC 进展。重启后再次对账 |

异步提交演练通过回环地址上的 HAProxy 把 h2c 请求交给 Python 故障注入器，禁用代理重试，在转发前拒绝 gRPC 以测试内部 HTTP 回退。两个 Router 仍共用同一个真实 TSO。另一台 Router 先在同一分片读取不同的键，建立更高的读取时间戳，使协调者需要推进时钟。恢复者可能已有足够高的时间戳，因此在主锁决议到达 Cell 前拦截对应的 `ResolveLock`。暂停进程时代理继续响应 HTTP/2 保活，以便覆盖实际 RPC 截止时间。

### 热点转账的核账方法

[无幂等键的演练](../crates/simpledb-bin/tests/hot_async_drill.py)为每个写线程分配独立的回执行，每行用 40 位记录 40 次转账尝试。每笔业务写只发一次。成功响应须有对应位，409 冲突及明确标为 `rejected` 的请求不得落账。收到 `unknown`（SQLSTATE `08007`）或连接中断时，按实际回执判断是否提交。每位还对应可重建的金额，回执计数必须等于置位数。账户余额和笔数必须与这些回执完全一致。报告中的 `unknown_committed` 是未知结果中实际提交的笔数。Router 重启前最后一次采样可能漏记仍在完成的事务，`async_lower_bound` 仅供确认该路径确实被执行。每个进程的多项指标从同一份响应取值，采样暂时失败时最多额外尝试 3 次并记录 `metric_retry`。持续失败或缺少必要指标会中止演练。

[幂等键演练](../crates/simpledb-bin/tests/hot_replay_drill.py)遇到提交结果未知的响应时，仅用原键和原始请求重放。成功逻辑事务数、重放次数、写重试和读重试分开报告。两组演练都会检查故障期间读到的成功快照。故障和争用期间可能出现可重试的 408、409 或 503，需同时检查重试次数和恢复后的积压。

带幂等键的批次在需要按主键预加锁时，先在本地 Router 按租户、表和主键排序后的第一个目标排队，再获取事务时间戳。调换语句顺序不会改变排队位置的选择。每个批次只占一个本地锁槽，跨 Router 的冲突检查和幂等决议仍由各 Cell 执行。

两组演练都输出 `write_window`，用于同配置、同故障计划的前后对照。窗口包含故障停顿和最后在途写入的耗时，不含冷启动和对账。分位数按最近秩计算，单位为毫秒。`http_attempt` 包括失败的写请求。

- 带键组的 `logical` 从同时发往两台 Router 开始，到两份结果都收到为止，包含退避和重试。每键的两次初始请求均不算重试。`keys_per_sec` 表示每秒完成的唯一键数，`retries / keys` 表示每键额外写请求数。`retry_reasons` 区分版本冲突、选定提交时间低于最小值、锁冲突和在途决议等。首次丢应答演练及冷启动后的逐键查验仅纳入全程统计，最终以 `verified` 为准。
- 无键组的 `ack` 只统计成功应答，`committed_per_sec` 根据实际回执计算。对照 `hot_committed` 和 `committed_by_group` 检查热点账户是否持续前进。`router_tx_retries_lower_bound` 是两台 Router 各自采样的内部重试下界，重启时可能漏记最后几笔。它与带键组的客户端写重试口径不同。检查 `drained` 和 `reconciled` 的未决锁和 WAL 积压，并核对计划故障是否全部执行。

### 独立账户压力测试

`stress` 的预装阶段最多 4 个客户端同时写入，每批使用固定幂等键。仅在收到可重试的 HTTP 503 或明确确认这一笔事务已回滚的 409 时退避，最多重试 5 次。`seed.retries` 记录总重试次数，`seed.rolled_back` 单独记录已回滚的次数。其余 409 直接失败。预装结束后用第二个 Router 校验行数，再开始计时。

压力测试以 HTTP 请求计数。先用 `SHOW PARTITIONS` 核实实际分布和每个账户对的所在 Cell。每个工作线程每 10 个请求包含 7 次主键读、2 次双语句转账和 1 次跨 Router 重放。脚本默认在计时段内不因错误重发业务请求。输出每类请求 P50、P95、P99 和混合请求速率。每 10 秒记录三个主 Cell 的未决锁数、WAL 排队事务数及字节数、最大排队年龄、拒绝计数、最小持久化 LSN 和最小 GC 下界。采样最大值可能低于真实峰值。脚本还会在装载后和对账后记录 etcd 的最大成员数据库字节数和修订号，若成员报告错误则失败。账户对彼此独立，测试不覆盖同一热点键高度争用。服务在同一台虚拟机运行，使用 LocalFs 和同步 WAL，数据库未配置副本。etcd 共识成员与数据库副本是不同层次的容错机制。

当 etcd 返回暂时不可用或单次 RPC 超时时，只对可重复的控制面请求退避重试，包括只读目录查询、空租约申请、同键共享登记和释放。两次退避分别为 60 和 400 毫秒。独占登记、业务写入与 DDL 提交决议不能按这个规则重发。该演练使用默认 2 秒的 etcd RPC 超时。单个请求的总等待时间还取决于访问租约和事务阶段。已发出但无法核实的决议可能返回 `unknown`、SQLSTATE `08007` 和 `retryable=false`。未发出的请求可返回 `rejected`。

`--wal-retries N` 单独验证背压下的业务对账。仅在收到明确的 WAL 队列拒绝且响应标为可重试的 503 时重发原批次。再次收到同一幂等键仍在提交的 503 时继续等候，最多退避 N 次，每次从 100 毫秒开始翻倍。使用相同 Router、请求体和幂等键。连接错误、普通 503、事务回滚和任何读取错误仍会导致该轮失败。`committed.retries` 是额外 HTTP 次数，`attempts` 为实际总尝试次数，`recovered_replays` 表示首次逻辑转账在退避后的成功应答带有重放标志。吞吐按逻辑请求数计算，延迟包含退避与所有重试。不可把这种模式下的成功当成所有 HTTP 请求一次成功。

如果最老 WAL 请求已用掉一半时间预算，分布式写 RPC 在取锁前等待队列推进，最多等待一个年龄预算且不超过一秒。准入阈值、WAL 同步方式和业务幂等键保持不变。读取遇到事务锁时也可能触发 WAL 写入。若清锁过程中收到忙碌响应，Router 在原读时间戳下最多额外重读两次。客户端不会替这类 SELECT 重试。压力阶段出现 503 时，检查 `failed` 行中的 `rejected` 与 `rejected_age` 相对 `initial` 的增量。前者记录 WAL 准入拒绝总数，后者只计因最老事务等待超过阈值而被拒绝的次数。队列恢复后 `oldest_us` 可能已下降到零。etcd 的告警摘要用于对照时间，不能单凭同时出现慢请求判定根因。计时段内任何最终未成功的逻辑请求都会导致本次压测失败，保留该次日志再单独复跑。

`drill` 的 `access_revisions` 分别统计 100 次普通表和分区表点查期间的 etcd 修订增量，包含后台活动。普通表独立点查只查目录版本，分区表短时突发请求可以共用登记。持续的登记和释放会增长 etcd 修订历史。长时间运行时需监测各成员数据库大小、空间配额、写盘延迟和选举情况，按集群运维策略压缩历史和整理空间。脚本不对 etcd 做全局压缩，不调整 WAL 同步级别。

## 恢复判断

- GC 先用当前请求、事务及历史快照限制候选时间，再刷新目录并检查所有相关 Cell 的锁，发布时重新检查活跃登记。任何所需 Cell 缺席时暂停推进。这样即使写入在清点锁的过程中结束，压缩也不会提前回收次锁恢复所需的主锁决议。
- 同一条查询在处理多笔事务的次锁时保留原快照。每笔事务最多处理 6 次，每次分片读取最多处理 128 次。遇锁满 1 秒后不再发起新的解锁尝试，已发出的 RPC 仍受各自的超时限制。

- 全局目录中的 DDL 记录包含原版本、任务时间戳、目标 Cell 及各表前后物理 ID。已登记任务的独占持有者每 3 秒续约，租期为 12 秒。后台每 2 秒查找未完成任务。失去持有权时不能再提交或清除任务。
- 目录仍为原版本时丢弃暂存数据。目录已推进一个版本时将目标表定义同步到所有参与 Cell 并清理上一代前缀。只有所有目标确认后才清除记录。恢复过程中再次中断时可重复执行。若版本或表身份不符则中止并保留记录。检查原始集群及路由，禁止人工跳过校验。
- 进程级演练通过日志识别精确中断阶段，并在存活 Router 的日志中匹配同一任务 ID。若错过窗口、请求已完成或恢复超时，脚本直接失败。持续集成中的[分布式回归测试](../crates/simpledb-bin/tests/distributed_v20_e2e/boundaries.rs)还会直接核查暂存前缀、延迟到达的回填请求、仅部分 Cell 已删表以及旧任务对同名新表的影响。
- 按任务 ID 检查 Router 日志中的 `distributed DDL prepared`、`distributed DDL committed`、`recovering distributed DDL` 和 `distributed DDL reconciled`。旧版本遗留的无记录中断任务无法据此自动推导处理结果。

