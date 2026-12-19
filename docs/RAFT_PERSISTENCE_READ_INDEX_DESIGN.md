# Raft 写稳与点读证明解耦方案

**首版只并行发起读探测。** 每个 Data Raft 组仍由一个 Driver 独占。在稳定 Leader 仅把提交位置写入 HardState 时，允许一批已到达的当前点读提前发出 Safe ReadIndex 心跳。网络可以往返，响应可以入队。原写批成功写稳并按序应用后，Driver 才处理响应、取得 ReadState、交付读证明。每组至多一个在途写批、一个提前发出的读批。**写稳次数、写回执条件和读可见性规则保持不变。**

首要目标是压低慢盘下混合点读的尾延迟，并在相同读服务质量下提高可持续写入量。纯写没有直接提速机制。本文以本地 `main@33b0cec` 为改造起点。第 1 节复算改造前数据，第 2～8 节记录设计与验收标准。五个 PR 的改动已一起实现，两个新开关默认关闭，实测结论见[实施与验证](#实施与验证)。

## 1. 上轮数据能回答什么

[上轮三节点报告](MULTI_RAFT_WRITE_PERFORMANCE.md#L201)中，最终组合对原始构建的三轮混合吞吐配对中位变化为 +3.9%，混合读 P99 为 +31.5%。第三轮每笔点读平均等待 D 证明 15.77 ms，之后还要等排序 5.96 ms。另一次设备负载较轻的[独立复测](MULTI_RAFT_WRITE_PERFORMANCE.md#L295)中，闭环吞吐 +32.2%，读 P99 −20.0%。两次的共享设备负载、选主位置都可能影响结果。

本次从已有 `metrics.jsonl` 重新计算，只取最终候选每个 D 组 **Leader** 的计数差。每行合计三轮、每轮三个 D 组。下表中的“进度同步”指当前代码对非空写批且 `!must_sync()` 的计数，仍会同步写盘。这个集合比首版可优化的集合宽。

| 数据集与窗口 | 进度同步次数 | 进度等待 / 全部 Ready 写等待 | 进度等待 / 三组累计窗口 | 开始等待时队列有占用 |
|---|---:|---:|---:|---:|
| `profile-three / 04-mixed` 闭环 | 6,601 | 40.306 / 85.252 s，47.28% | 36.75% | 2,104 次，31.87% |
| `profile-mix / 02-mixed` 闭环 | 15,394 | 34.921 / 71.240 s，49.02% | 38.29% | 5,302 次，34.44% |
| `profile-mix / 01-mixed` 定速 600/s | 6,913 | 15.910 / 33.958 s，46.85% | 21.72% | 1,237 次，17.89% |
| `profile-three / 03-write` 纯写 | 6,772 | 36.396 / 76.085 s，47.84% | 39.68% | 224 次，3.31% |
| `profile-three / 02-read` 纯读 | 18 | 0.074 / 0.310 s，23.83% | 0.11% | 7 次，样本很少 |

**复算口径。** 本机 OrbStack Ubuntu 的 `/var/tmp/simpledb-p5/{profile-three,profile-mix}/oltp-B-{1,2,3}-candidate/metrics.jsonl`。取各标签的 `-before` 与 `-after`，按 `(peer, group)` 配对。组 2、3、4 在各窗口内的采样均核对了 Leader、term、config_index 未变。只加总 `peer == leader` 的增量。第三列为 `ΣΔprogress_sync_us / ΣΔready_sync_us`，第四列为 `ΣΔprogress_sync_us / (3 × ΣΔat × 10⁶)`，末列为 `ΣΔprogress_with_backlog / ΣΔprogress_readies`。按采样边界差分，包含排队、写盘、唤醒及少量边界偏差。多个组可共享一次物理刷盘。

**能优化的部分。** 纯读几乎不经过这种等待。纯写即使等盘很久，通常也没有目标点读。闭环混合存在较大的重叠窗口，但[现有计数](../crates/simpledb-consensus/src/driver.rs#L851)只检查发送端剩余容量，包含已预留的槽位，既看不到 `carry` 里的事件类型，也漏掉等盘开始后才来的读。不能据此计算命中率，或把上轮 D 刷盘线程累计等待占比 81% 当作请求可节省的时间。

### 单次命中的上限

从该批读具备发包条件的时刻起，令 `S` 为本次剩余写稳等待，`A` 为随后有序应用用时，`Q` 为发出证明到满足多数派所需的真实响应抵达本机队列的时间，`G` 为并行等待排序锁的用时。先忽略队列中其他事件、调度和重试。

```text
今天    读到达 ── 等写稳 S ── 应用 A ── 发心跳 ── 应答 Q ── Raft 确认 ── 绑定视图
方案    读到达 ┬─ 等写稳 S ── 应用 A ──────────────────┬─ Raft 确认 ── 绑定视图
               └─ 发心跳 ── 应答 Q ── 留在原队列 ──────┘

理想等待    max(S + A + Q, G)  →  max(S + A, Q, G)
可省时间    ≤ min(S + A, Q)
```

例如剩余写稳与应用共 5 ms，多数派往返 2 ms，锁等待 1 ms，则理想等待从 7 ms 降到 5 ms。若锁等待 8 ms，这次重叠对完成时间没有直接贡献。若 Follower 因为提前的心跳多刷一次盘，`Q` 本身还会变大。实际还要看应答前面有多少写、锁提前让位是否减少、读批是否变小。**只对命中的请求估算重叠，整体吞吐和 P99 用对照实验判定。**

## 2. 改动边界

| 位置 | 改造前行为 | 设计约束 |
|---|---|---|
| [Driver::run](../crates/simpledb-consensus/src/driver.rs#L1183) 与[相邻事件处理](../crates/simpledb-consensus/src/driver/adjacent.rs#L103) | 单组串行消费事件，可能已把下一条取到 `carry`。读先封批，最多 64 个等待者共享当轮证明 | 仍只有该 Driver 能改 RawNode。只看队首连续点读，不另设抢占写或控制事件的优先队列 |
| [Driver::ready](../crates/simpledb-consensus/src/driver.rs#L786) | Leader 可先发 `take_messages()`。非空写批等待 `sync_ready`，再处理持久化后消息、LightReady 和应用 | 保留原写批。只在需要提前发包时切换到异步追加契约 |
| [Journal](../crates/simpledb-consensus/src/disk/sync.rs#L230) 与 [Disk](../crates/simpledb-consensus/src/disk.rs#L319) | 后台已跨组收批，最终 `engine.write(batch, true)`。`initial_state` 从引擎读 HS | 拆出提交与完成通知。只给该 RawNode 提供待写稳 HS 的私有可读视图，持久化仍以原写批成功完成为准 |
| [Driver::apply](../crates/simpledb-consensus/src/driver.rs#L731) | 每项检查连续性，状态机成功后推进 applied，匹配提议 token 并可立即回复 | 写稳检查必须在进入 apply 循环之前。不能仅在 `ready()` 末尾拦回复 |
| [点读入口](../crates/simpledb-server/src/native/data.rs#L380) 与 [order_point](../crates/simpledb-server/src/native/data/pipeline/point.rs#L14) | 有竞争时已并行排队取锁和请求证明，先得锁最多为在途证明预留 1 ms | 只改变第一次证明的发起时间，保持排序、让锁、重验和 SST 读取方式 |

### 为什么要用两个 Ready

依赖固定在 [raft-rs 0.7.0](../Cargo.lock#L2765)。[RawNode 源码](https://docs.rs/raft/0.7.0/src/raft/raw_node.rs.html#470-478)规定取出 Ready 后，在交还前不能调用改变内部状态的接口。`read_index` 内部也会执行 `step`。把原 `sync_ready().await` 改成 `select!`，一边留着原 Ready 一边直接调用 `read_index`，违反此契约。

[异步追加 API](https://docs.rs/raft/0.7.0/raft/raw_node/struct.RawNode.html#method.advance_append_async)要求更新已可由 Storage 读取。`advance_append_async(N)` 只登记更新，之后可生成读心跳。还要再取一次纯消息 Ready `N+1` 才能正常发包。只登记读请求、不发消息，无法重叠往返。`on_persist_ready(k)` 累计确认到 `k`，而[普通 advance_append](https://docs.rs/raft/0.7.0/src/raft/raw_node.rs.html#669-699)会隐式确认至已取的最大编号。在 `N` 尚未写稳时，连纯消息的 `N+1` 都不能走普通 advance。

**不引入第二个 Raft 驱动，不手工凑票，不缓存上一轮多数派证明。** 心跳响应可改变复制进度、触发补日志并结束其他读，统一交还原 Driver。Follower 继续等待其自身依赖持久化的消息。客户端和节点间 HTTP 协议、默认配额、同步写入、Balanced 备份和 Strict 发布条件均不变。

## 3. 谁能进入窗口

先检查便宜条件，再检查 Ready。任一不满足，走原路径。以下都是首版限制，后续放宽需要单独证据。

1. **调用方明确。** 在[发起端](../crates/simpledb-server/src/native/data.rs#L711)沿用 `ConcurrentPoint`，要求 `point` 已开、Balanced、当前非历史快照且 `snap.ts == snap.ticket.first`。接收端复核本地模式、开关和请求种类，只给 Leader 本地消费的**首次**证明使用新增的进程内 `Peer::read_index_point()`。发起端掌握完整快照，接收端只有 `Access`，不能假装能从它重建历史标志。标识只决定调度，不授予读取权限。
2. **区分用途。** 在 `Action::Read` 保留现有 `local` 提示语义，另带内部用途。`read_index_local()` 也用于条件写、未决事务和后台读。它们与 Meta、Strict、`SmallPoint`、Follower 视图、普通屏障、重证明、事务决议及归档操作都走原路径。关闭候选时恢复原有读合批行为。
3. **组稳定。** 当前为 D Leader，`applied_term == term`，三名稳定投票者，无转主、待生效配置、联合配置或 Learner。Driver 已完成启动回放，Journal 健康，前序 Ready 均完成。没有旧的 `Reader`、待处理 ReadState 或 raft-rs 内部未完成读，包括等待者已取消的上下文。只从正常事件循环进入，首版限定同任期成功的普通追加应答推动提交。
4. **只有提交位置改变。** 取到 `N` 后，与最后一次已确认的 HS 比较，任期和投票不变，仅 commit 增长至 `H`。无 SoftState 变化、新日志、快照、持久化后消息或既存 ReadState。`must_sync() == false` 只是必要条件。`A₀` 为真实已应用位置，首版要求 `A₀ < H == raft_log.committed == 已写稳日志尾 == 本地日志尾`，且本次 `committed_entries` 恰好连续覆盖 `[A₀+1, H]`，均为本任期普通项。截断到多次 Ready、夹带后继提议、配置项、未知尾部都退出。
5. **队首可用。** 先检查 `carry`，再看同一个 `rx`。只收已到的连续合格点读，取满当前等待者预算或 64 个即止，关闭合批则最多 1 个。第一条不合格事件原样保留并停止，包含第二个 Follower 的追加应答。直到原 Ready 收尾都不再找另一批。过滤过期、取消和超额等待者，沿用原截止时间和许可记账，禁止为凑批额外 sleep 或 yield。

最后一条很可能限制收益。第二个 Follower 的应答若经常排在读前面，就记录这种阻塞的占比。首版不扫描队列深处，不跨过它提前放行读。普通路径若混合了需要 Follower 追赶的读，仍按原实现为整批发送完整提交提示。提前批在首个不同用途事件之前封口，迟到者必须另起一轮。

## 4. 单组状态机

### 4.1 提交一次，按需切换

在 [disk/sync.rs](../crates/simpledb-consensus/src/disk/sync.rs#L230) 把现有入队部分提为同步调用 `submit_ready(batch, trace) -> Result<SyncTicket>`，票据持有一次性完成接收端。原 `sync_ready` 仍可包装成“提交后等待”。继续复用当前阻塞线程、每个 Journal 的队列、合并上限和故障隔离。**仅仅构造 Rust Future 不会执行入队。** 先实际提交，才能与网络并行。

在 Driver 内让事件循环和 Ready 处理共享同一个带 `carry` 的收件器。建议将候选逻辑放入 `driver/overlap.rs`，保留一个公共的同步收尾函数。以下为控制流，所有分支都拥有同一张票据。

```text
取 N，检查资格，prepare 一次，照常发送 N 允许提前发送的消息
不合格                                 → 走原有同步处理
合格                                   → 提交写批，取得 ticket，仍持有 N
  优先观察 ticket，再检查 carry 或等待队首事件
  ticket 先完成且成功                   → 原同步收尾，绝不重复提交
  队首不合格或没有有效等待者             → 保留未处理事件，等原 ticket 成功后同步收尾
  合格点读先到                           → 有界封批，再检查 ticket
    若写盘已成功                         → 原同步收尾，封好的读按原次序处理
    否则                                 → 安装 HS 私有视图，保存 N 的应用列表
                                           advance_append_async(N)
                                           生成并发出纯心跳 N+1，异步登记 N+1
                                           只等原 ticket，禁止第二次抢读
  异步分支写稳成功且 Journal 健康        → 确认连续 Ready，应用 N，恢复正常循环
  任一分支写稳失败或完成状态不明         → 隔离，绝不推进或确认
```

- **没有点读时保持原行为。** `select!` 优先检查写稳完成，不能因为读流量把完成通知饿死。预算只允许一次有限的队首检查。取出的合格读若改走正常处理，就先处理这批再处理此前保留的首个其他事件。复用原读批结构，禁止把请求重新塞回队尾。读批、`carry` 和通道合计的字节及等待者上限不能因预取而放宽。
- **事件顺序。** 窗口内不 `step` 网络消息，不处理反馈、新写、选举、转主、成员变更、快照、检查点或停止。它们保持原 FIFO 顺序。沿用 `MissedTickBehavior::Skip`，不另起 tick 任务，不制作心跳保活。已有到期 tick 时不抢新读，长写稳结束后按原循环恢复调度。若复制或探测发送失败，收集反馈，等登记完成、写稳成功后按原顺序提交，禁止在两个 Ready 之间重入。
- **异步分支只为真命中付费。** 若只想验证原本就已排队的点读，可先启用仅检查 `carry/try_recv` 的子集，再对照“等盘期间也监听队首”。两种都复用同一套 Ready 收尾，均不为点读延长写稳等待。没有合法读时不分配 token、不装覆盖层、不生成第二个 Ready。

### 4.2 三类进度分别维护

| 进度 | 作用域与更新条件 | 绝对不能据此做的事 |
|---|---|---|
| `pending_hs = (N, hs)` | 仅归当前 `Disk` 和 RawNode 所有，异步登记前 [Storage::initial_state](../crates/simpledb-consensus/src/disk.rs#L376) 已可读到它。`entries/term/last_index` 和配置仍来自原存储 | 不能对外当成可恢复提交点，不能推进状态机、归档、截断或回复 |
| `durable_hs` 与 `persisted_ready` | 前者由 attach 的持久状态初始化，普通 HS 写、快照和 checkpoint 成功时同步更新。后者是本次 Driver 生命周期内已确认的连续 Ready 编号 | 不能用 `last_index`、引擎提前可见的数据、批次入队或 `WaveGuard` 替代写稳成功 |
| `applied` 与 `applied_term` | 仅由逐项成功的状态机应用或已有快照安装流程推进 | 取出 `committed_entries`、生成 ReadState 或登记 Ready 均不代表应用完成 |

`Ready.number` 只在本次 RawNode 生命周期内有意义。票据关联组 UUID、当前 Driver 实例及编号，读批另记 term、配置索引、完整 ctx、`required_ready = N` 和最低读位置 `H`。同一组重启后从磁盘重建，不能接收前实例的回调。HS 的缓存与覆盖层各一份，每组常数空间。将应用列表移入在途对象，沿用既有 Ready 大小上限，禁止复制整份日志。

正常路径的 LightReady 仍可生成只在内存推进的 commit。[当前实现](../crates/simpledb-consensus/src/driver.rs#L913)已区分它和已写稳日志。不能新增全局断言 `durable_hs.commit >= applied`，也不能据此跳过本次确实存在的 HS 写批。`Status.stable` 继续表示日志尾。原日志可能早已写到 `H`，这正是需要再记录 `N` 是否完成的原因。

### 4.3 交还 N，生成 N+1，最后确认

1. **保存原工作。** `N` 已按原接口取走可提前发送的消息。保存它的编号、HS、应用项和发送失败反馈。检查无持久化后消息、无旧 ReadState，确保整个应用区间已取全。安装私有 HS，交还 `advance_append_async(N)`。此时禁止调用普通 `advance` 或 `advance_append`。
2. **只允许一次本地发起。** 交还后先看 `has_ready()`。若仍有工作，不调用 `read_index`，保留封好的读，先等票据，确认到 `N` 并恢复常规驱动。否则将封好的等待者与全新 ctx 绑定，再调用一次原生 Safe ReadIndex。只有 `has_ready()` 为真时才能取下一张 Ready。检查生成的 `N+1` 编号连续，且只有本 Leader 发往本配置投票者、任期和 ctx 精确匹配的 `MsgHeartbeat`。不允许 HS、SoftState、日志、快照、已提交项、ReadState、持久化后消息或其他消息。先完整校验，再通过原 `take_messages/dispatch` 发包、`advance_append_async(N+1)`。不绕过 RawNode 自行拼装心跳。
3. **只有原写批能解锁。** 真实成功且 Journal 健康后，更新持久 HS、移除私有覆盖，调用一次 `on_persist_ready(N+1)`。这是因为 `N+1` 已验证无任何持久化负载，且前面只有已成功的 `N`。未生成后继时只确认到 `N`。不能用当前最大编号猜测。异步接口不返回 LightReady，不得再次交还 `N`。按原顺序处理发送反馈和保存的应用列表，继续驱动 `has_ready()`，直至正常收尾。
4. **先应用再处理响应。** 从 `A₀+1` 开始逐项调用现有 `apply`，每次成功才 `advance_apply_to(index)`，再按提议 token 返回对应回执。原写不等这批读的多数派。恢复消费后，即使读响应已经入队，也必须排在更早的事件之后。原生 Raft 处理真实应答并输出 ReadState，才可能交付读证。
5. **不符合预期时停止。** 调用 `read_index` 后若没有预期的纯消息 Ready、混入额外工作或编号错乱，禁止丢弃额外写、假确认、逆向恢复 RawNode 或重新提议。停止该组服务，等已提交的写批收尾，记录组、任期、编号和异常类别，以真实持久状态重新打开。这个路径是程序不变量破坏，单列报警并停用实验。

### 4.4 证明和业务可见性

```text
可以交付提前读证明 =
    当前 Driver 和组 UUID 匹配，未停止，Journal 健康
    且仍为可服务 Leader，任期与配置索引未变，无转主或配置过渡
    且收到原生 ReadState，完整 ctx 命中，R = ReadState.index ≥ H
    且本次 required_ready 已写稳，连续 applied ≥ R
    且等待者未取消、未超时
```

由 Driver 在[原读完成位置](../crates/simpledb-consensus/src/driver.rs#L924)检查真实状态，不能只查上一轮发布的 `watch` 或 `is_leader()`。按现有语义返回已应用的 `Position`。ctx 只交付一次，后来的请求不能挂上已发出的证明。任期、配置或转主条件不再成立就使读批失效，禁止拿新任期的回复补足旧证明。超时只取消该等待者，不撤销已发的 Raft 操作。

**为什么读不会跨过先前成功的写。** 在读批封口后才取本轮提交点。之前已确认的写已经过多数派并应用，必在当前合法 Leader 的已提交前缀内。Safe ReadIndex 仍验证本轮的多数派。即使在写稳前便收到响应，也无法在 `N` 完成且连续应用至 `R` 之前交证。没有多数派时，磁盘再快也不能授权读取。若处理到更高任期或新配置，原批失效。

**证明到手后仍执行原业务协议。** [bind_point](../crates/simpledb-server/src/native/data/pipeline/point.rs#L100) 继续要求 `read_ts < min_commit`，检查时钟、ReadFloor、轮次、未决事务、发布及视图前后的一致性。未绑定则按 [local_read_inner](../crates/simpledb-server/src/native/data.rs#L455) 取排序锁、执行 `slot.enter`，检查最新状态是否超过证明，仅按现有规则加强到同一领导权下的已应用前缀，否则重新证明或拒绝。需要 ReadFloor 时仍走有序提议。释放锁后读 SST，返回前复核任期与领导权。禁止用 Raft 的 `H` 直接充当 SQL 快照时间戳。

## 5. 防止把等待转移给 Follower

这是最容易抵消收益的一处。[现有 local_read_index](../crates/simpledb-consensus/src/driver/adjacent.rs#L37) 只有在 `applied == committed` 时才会限制新读心跳携带的 commit。本方案命中时恰好 `A₀ < H`。直接沿用旧函数会发送原始提示，可能让 Follower 在回复前多同步一次 HS。[raft-rs 发出的提示](https://docs.rs/raft/0.7.0/src/raft/raft.rs.html#852-873)是 `min(matched, committed)`，[Follower 处理心跳](https://docs.rs/raft/0.7.0/src/raft/raft.rs.html#2515-2529)时先执行 `commit_to`。

例如 Leader 正把 commit 从 100 写到 104，Follower 已有日志 104，但只获知提交到 100。若新读心跳提示 104，Follower 也可能要等本地进度同步。将新探测的进度提示限制在已知的 100，可以让它先确认本任期的 Leader。Leader 的 Safe ReadIndex 仍记录 **104**，读也必须等到 104 写稳并应用。需要 Follower 追赶的读不适用。

建议做两组可独立开关的实验。

- **完整提示组。** 使用原生 `N+1` 消息，不修改 commit。先验证顺序、安全性和新增的 Follower 同步开销。将该组作为归因对照。
- **受限提示组。** 只在第 3 节全部条件成立、原提交搭载功能开启、`[A₀+1,H]` 全为已写稳的本任期普通项时，允许对 `N+1` 中每条全新探测额外判断。只对本批 ctx、当前任期和配置内的目标投票者，且 `p.matched >= msg.commit`、`last_config <= p.committed_index < msg.commit` 时，把该条提示降到 `p.committed_index`。其他目标保留原提示。条件不足时宁可多一次同步，也不能猜测进度。

只改一次出站进度提示，绝不改 ReadState、Raft 的 committed、匹配进度、法定票数、应答内容或 Follower 持久化条件。普通 tick 即使复用相同 ctx，仍须传播原提交进度，Append、重发、配置和完整屏障同理。不得直接放松原函数的 `applied == committed` 检查。观察两侧进度同步、Follower 提交及应用滞后、追平时间、切主和读心跳回包率。若每笔写的总同步成本增加或拖慢追赶，保持关闭。

## 6. 失效与恢复

| 情形 | 处理方式 |
|---|---|
| 读超时、取消、应答迟到、重复或丢失 | 逐个回收等待者，绝不让迟到的读复用旧 ctx。所有人取消也要收完原写批。没有合法多数派就不交证，写不等待证明 |
| 转主、配置操作、更高任期消息排在响应前 | 按原顺序处理。一旦本轮授权失效就拒绝旧读。不得用尚未处理的消息伪造授权，也不能让应答插队。已提交写仍按原规则应用 |
| 发送拥塞、原路应答超时或旧端点 | 沿用[现有传输](../crates/simpledb-consensus/src/transport.rs)的认证、限流、反馈和普通应答回退。HTTP 成功和收到任意一个包都不能直接完成读 |
| 写稳失败、I/O panic、完成通知意外丢失 | 不确认该 Ready，不应用它的列表，不回复成功。沿用[共享 Journal 故障隔离](../crates/simpledb-consensus/src/disk/sync.rs#L161)，完成状态不明也要封闭该写入通道，直至重新打开。已受理且无法认定结果的写返回 `CommitOutcomeUnknown`，按原事务身份查证。其他独立 Journal 保持原故障域 |
| 状态机中途失败 | 不跳过失败项，保留此前已正确交付的前缀。隔离该副本，后续写结果不明，读失败。恢复走原快照与日志重放 |
| 停止、任务取消或重开副本 | 停止接收新窗口，先让已提交写批结束。票据随 Driver 被丢弃也不能取消底层写。写队列持有该组 [Lease](../crates/simpledb-consensus/src/disk.rs#L42) 的共享引用直至物理写返回，避免旧批覆盖重开的同组。不得让旧完成通知唤醒新实例 |
| checkpoint、归档、日志清理、快照安装 | 组内控制仍串行。`log_range` 只认真实已应用范围。直接到 Journal 的 [purge_log_files](../crates/simpledb-consensus/src/driver.rs#L595) 仍按已持久的压缩边界工作，禁止将私有 HS 用作回收依据。覆盖层不进入备份或恢复数据 |
| 崩溃后重启 | 只认引擎实际恢复的 HS、日志和快照。写稳返回前崩溃允许写入已落或未落，不能预判其失败。写稳后通知前、通知后应用前、应用后回复前分别验证。全部临时证明和 Ready 编号作废，已确认写必须可查且不重复生效 |

## 7. 实施顺序和停止条件

改动按五个 PR 划分，开关均默认关闭。下表保留各阶段的验收要求。

| PR | 改动 | 合入前应拿到的证据 |
|---|---|---|
| 1　分解等待和命中率 | [data.rs](../crates/simpledb-server/src/native/data.rs#L410)、[driver.rs](../crates/simpledb-consensus/src/driver.rs#L1183)、[传输层](../crates/simpledb-consensus/src/transport.rs) 标记首次点读用途，增加采样，记录队列顺序与 Ready 时间段。离线重放资格，不改调度 | 分清提交前已排队、等待时才到、前方有其他事件、旧证明未清、日志或配置不合格的占比。给出慢读请求中可重叠的时间分布和采样本身的开销 |
| 2　拆分提交与完成 | [disk/sync.rs](../crates/simpledb-consensus/src/disk/sync.rs#L230)、[disk.rs](../crates/simpledb-consensus/src/disk.rs#L261) 增加票据和生命周期保护，跟踪实际 HS，原驱动仍同步等完 | 同步次数、合批、消息和应用顺序一致。测试取消、合并失败、panic、停止后重开、checkpoint 更新 HS、覆盖层不污染恢复 |
| 3　提前发起一批证明 | [Driver](../crates/simpledb-consensus/src/driver.rs#L786)、[设置入口](../crates/simpledb-server/src/native/membership.rs#L197)、[实验开关](../crates/simpledb-server/src/native/optimizations.rs#L30) 增加 `ready_read_overlap`。依赖 `point,ready`，使用完整提交提示 | 可确定地观察到写稳前已发探测、写稳前无成功、应用前无交证、写完成不等读、第二张 Ready 不隐式确认第一张。对比提前和正常路径 |
| 4　控制 Follower 写放大 | [adjacent.rs](../crates/simpledb-consensus/src/driver/adjacent.rs#L37) 独立加入 `overlap_commit_hint`，仅随 PR3 生效 | 相对 PR3 单独核算 Follower 同步和读时延，证明完整读、tick、选举、追赶及旧 ctx 行为正确。已有提示足够时可省略本 PR |
| 5　三节点验收和回退 | 扩展[同版对照](../crates/simpledb-bin/tests/phase5_compare.py)和[负载脚本](../crates/simpledb-bin/tests/native_bench.py)，回读配置，形成逐轮性能、正确性和恢复记录 | 满足第 8 节的门槛才讨论默认开启。未达标时保留关闭状态并记录主导的等待段 |

**PR1 的决定点。** 按组采样完整短窗口，保留窗口内全部事件次序，避免零散抽样漏掉拦在读前面的事件。采样记录进程启动代际、组、任期、配置索引、Ready 编号、匿名读批编号和单调时间。记录请求入队、前序事件类型、发起写稳、Journal 开始和结束、应用结束、探测入出站队列、应答入队和 step、原生 ReadState、交证、取锁、让位、绑定与返回。区分 `carry` 和通道，按原 FIFO 离线还原第一段连续点读。不得为观测提前消费队列。避免把 token 或键值作为常驻指标标签，使用采样日志，避免直接改变位置编码的 Status RPC。

- **基线估算。** 对每个点读关联同组同一等待窗口。无法进入的请求记 0。能进入的用剩余同步与应用时长和该轮实际多数派往返的较小值估算机会，再扣除已被取锁覆盖的部分。用逐请求估算后重新计算分位数，禁止直接相减不同阶段的 P99。分别报告合格首次点读数占全部首次点读的比例、真正提前发出的比例，以及原始最慢 1% 点读中这两个比例。这个反事实估算只用于筛选，网络与合批会随调度改变。
- **候选实测。** 用 Leader 本机时间，把实际探测发出到有效应答入队的区间，与原写批剩余等待和应用区间求交。用最终产生 ReadState 的处理记录反查，区分发送排队、应答排队和真正重叠。另计提前读批宽度、超时让锁、重证明、原路回包、Follower 增量同步、每笔成功写的总刷盘次数。`read_queue_us/read_requests` 是每请求均值，`barrier_us/read_rounds` 是每轮均值，不能相加当作点读延迟。
- **是否继续。** 如果理想改善还落在同版对同版的波动内，停在 PR1。若机会主要来自取 Ready 前已排队的点读，可先验证更小的改动。在处理完追加应答、尚未调用 `ready()` 时，若能从当前任期、配置、无未稳日志和已知连续提议区间证明同等资格，就把队首点读封批并调用 Safe ReadIndex。心跳随这次 Ready 的普通 Leader 消息一起发出，保留同步收尾。无法证明资格时退回原路径。若主要受阻于其他事件、Follower 等盘、M 组排队或排序锁，分别处理对应瓶颈，禁止靠跳过前序事件提高命中率。

## 8. 统一验证与放行

### 先证明顺序

优先扩展[现有共识测试](../crates/simpledb-consensus/src/tests.rs#L225)，复用 [pause_flush / resume_flush](../crates/simpledb-consensus/src/disk/sync.rs#L152) 和失败注入。用事件屏障固定先后关系，超时只用于防止测试卡死。

| 实验 | 必须观察到的结果 |
|---|---|
| 日志已写稳，仅暂停 Leader 提交位置同步。发点读，先交付多数派应答，再释放写盘，最后释放状态机 | 暂停时已经发出新 ctx，真实应答已入队，但没有新写回执或读证明。恢复写盘仍要等应用。序号连续、返回新值，立即重启可核账 |
| 反过来先完成写稳和应用，扣住全部探测应答 | 原写如期完成。读仍等待，不能由普通心跳、HTTP 成功、旧 ctx 或重复同一票补齐 |
| 队首依次安排普通应答、控制事件、写、点读，另测 65 个读、混合用途、迟到和取消 | 无越序、无共享过早的证明、无泄漏。完整读仍使目标追赶。暂停期间堆入更高任期消息后再入队旧应答，旧批失效 |
| 单组、同 Journal 两组以及独立 Journal，分别注入失败、panic、丢通知、停止、重开、逐项应用失败 | 无虚假成功、无死等，故障范围准确。按第 6 节覆盖崩溃点，逐项查验已确认、未确认及重复请求，旧批不能写入新实例 |
| 普通项跨 Ready 上限、快照、配置切换、Learner、转主、负载中补副本 | 全部走同步路径或使旧证明失效。重点复用[跨 Ready 恢复](../crates/simpledb-consensus/src/tests.rs#L279)、[混合证明](../crates/simpledb-consensus/src/tests.rs#L579)和[乱序应答](../crates/simpledb-consensus/src/tests.rs#L669) |
| 同键读写、跨组 2PC、未决事务、ReadFloor、切换轮次、Strict、归档恢复 | 核对调用区间及逐键历史，先完成写后的当前读不得返回旧值。冲突、历史快照、读后写、跨组可见性与发布顺序满足[既有正确性标准](MULTI_RAFT_WRITE_PERFORMANCE.md#L536) |

### 再证明性能

1. **同版隔离变量。** 在本地 OrbStack Ubuntu 三节点三进程上用相同镜像、默认配额、同步写、客户端 HTTP、实际 M/D Leader 布局和卷布局。同一 Release 先跑两次关闭状态估计波动。基准固定上轮 `conditional,guarded,prepare,point,ready,lazy_refresh,seal_notify,read_reply,point_queue`，依次加 PR3、再加 PR4。另测改造前构建与候选全关，排除公共路径退化。至少三组成对交替，采样与正式性能分开，设备负载分层报告，不丢弃慢窗口。
2. **压力矩阵。** 正常盘、只延迟 Leader、仅一个 Follower 慢、两个 Follower 均慢、M 或对象存储独立受压分别测试。区分同机共享设备与独立卷。纯读、纯写、16 客户端 50/50 闭环、600/s 与 1,000/s 定速混合、独立读写队列固定读轨迹逐级加写。核对供给、实际发送、100 ms 准时率、漏发、完成、拒绝、超时及排空时间。补 SF1 原始 22 条单跑和并发逐值校验。
3. **放行顺序。** 先过正确性、冷启逐笔查账及备份恢复，再按[原有读门槛](MULTI_RAFT_WRITE_PERFORMANCE.md#L507)逐场景比较成功读吞吐、准时率、P50/P95/P99、漏发与超时，最后看**在读指标不退、队列不增长且能够追平的条件下，最大成功写速率是否上升**。单列纯写回归、每笔同步次数、Follower 滞后和选主次数。Balanced 仍跟踪确认至发布 P99 与未覆盖尾部，Strict 仍先发布再确认。仅有已命中请求加快、整体无净收益时不默认开启。
4. **回退。** 性能问题可先禁用提示调整，再禁用提前证明。按现有启动开关逐节点排空、重启、追平并验证服务。正确性异常立即停止新窗口，存疑副本隔离查账，不重放客户端操作。无磁盘格式和客户端协议变更。若扩展位置编码的诊断字段，先处理状态 RPC 兼容性，未验证前仅做同版开关切换。

**范围。** 本轮按一批一票据的设计实施。多写批并发、Follower 提前应答、应用线程独立和租约读都会扩大恢复与一致性边界，本轮不引入。

## 实施与验证

### 已实现的路径

| 改动 | 代码与使用方式 |
|---|---|
| 统计与资格 | [调用方](../crates/simpledb-server/src/native/data.rs#L410)给符合条件的首次点读单独打标。[计数器](../crates/simpledb-consensus/src/lib.rs#L67)由每个 Driver 维护，随[诊断扩展](../crates/simpledb-server/src/native/rpc/diagnostics.rs)返回，保留原位置编码前缀。应用及客户端不依赖这些计数 |
| 持久化 | [Disk::submit_ready](../crates/simpledb-consensus/src/disk.rs#L276)入队后交回[完成票据](../crates/simpledb-consensus/src/disk/sync.rs#L37)。待写 HS 仅供当前 RawNode 使用。提交的写批独立持有组租约，取消等待者不会取消磁盘写 |
| 提前证明 | [资格检查](../crates/simpledb-consensus/src/driver/overlap.rs#L233)与[单次抢读](../crates/simpledb-consensus/src/driver/overlap.rs#L265)只处理 FIFO 头部。最终由[正常读完成流程](../crates/simpledb-consensus/src/driver.rs#L924)核验 ReadState 和写稳、应用、任期、配置。无提前读时保留同步推进 |
| 提交提示 | [调整点](../crates/simpledb-consensus/src/driver/adjacent.rs#L78)仅接收已经验证过的纯心跳消息。原本地读的 `applied == committed` 条件保留 |
| 验证工具 | [顺序测试](../crates/simpledb-consensus/src/tests/overlap.rs)、[慢盘注入](../crates/simpledb-bin/tests/phase5_read_overlap.py)、[同卷回退](../crates/simpledb-bin/tests/native_conditional.py)、[按角色复算](../crates/simpledb-bin/tests/phase5_summary.py#L237)和[跟踪还原](../crates/simpledb-bin/tests/phase5_profile.py#L85) |

**开关组合。** `SIMPLEDB_NATIVE_OPTIMIZATIONS` 在进程启动时读取。`ready_read_overlap` 依赖 `point,ready`，`overlap_commit_hint` 依赖 `ready_read_overlap`。还要求 D 组启用提交进度搭载。诊断基线 `broadcast`、Meta 组和 Strict 不走提前证明。未修改默认值。使用同一构建时，移除末尾两个开关并逐节点重启即可恢复原调度。单独启用 `trace` 只做观测，正式吞吐测试关闭跟踪。

**如何读数。** 开启提前探测或 `trace` 时才采集 `eligible`，记录满足协议条件的进度写批，`blocked` 记录受队首类型、等待者无效或 tick 限制的窗口，写稳先完成时两者的差值也不等于命中数。`early_points / points` 统计已接纳的首次点读中提前派发的比例，包括投递失败的尝试。`early_rounds` 按封闭批次计数，`proved_points` 统计通过共识检查时仍有效的等待者。业务视图检查、SQL 完成量和最终核账需另看客户端记录。

同一轮两个投票者共用一个发送时间。`overlap_us` 从首个探测实际进入 HTTP 发送流程开始，到原 ctx 的有效应答入队和应用结束两者中较早的时刻截止。只有原批次取得合法证明且采到发送和应答时间才计入 `timed_rounds`，重叠均值用它作分母。若后续一轮的多数派让 Raft 一并完成了旧证明，旧轮没有可匹配的原始应答时不会计入该时长。该值包含传输和对端处理，只能说明实际重叠了多久。`point_trace` 的最慢 1% 按 D 证明和后续排序时间取样，排除无法配对的记录并单列数量。对照组只观测队首的一条请求，不推断后续读批宽度。

### 环境、取样与故障验证

本轮只在本机 OrbStack Ubuntu 内运行。先删除已停用的 SimpleDB 临时目录、过期镜像、配套私有 MinIO 数据与旧增量构建缓存，删除前统计约 72.7 GiB。保留原始报告、对照构建和 SF1 参考数据，重新建三节点离线镜像。每次从同一停止状态复制本地卷和对应的对象存储卷。三节点三进程共享一台虚拟机和底层设备，每进程 4 核、6 GiB，客户端走 HTTP，沿用默认数据库配额和同步写入。用于性能比较的共同诊断配置是 `SIMPLEDB_NATIVE_BASELINE=2pc`。

- **确定性顺序。** [九项提前证明测试](../crates/simpledb-consensus/src/tests/overlap.rs)覆盖关闭时只采样、应答先到、写先完成、65 名等待者、取消与迟到、转主与配置变更、写稳和应用失败等。另测共享 Journal 写失败、通知丢失、停止重开和私有 HS 不污染恢复。测试中冻结的是指定的写批或应用步骤。
- **两个真实进程崩溃点。** [子进程测试](../crates/simpledb-consensus/src/tests/overlap.rs#L469)在 D Leader 已经发出探测且真实投票应答已入队的条件下，分别卡在写稳后通知前、状态机应用后写回复前。读写均无提前成功。父进程发送 SIGKILL 并重新打开 Journal 和 Peer，验证任期、写稳、提交、应用位置及单次重放。该试验使用三个真实 Raft Peer 和测试状态机。
- **扩缩与失效。** 在三节点基线之外，补测了带负载的 3 → 4 → 5 → 4 → 3 在线扩缩。670 笔写入、804 行及 168 次因果读在缩回三节点和冷启后均通过核对。暂停独立的私有 MinIO 时，Strict 待发布写与 DDL 不会提前可见，超时后按原身份重试及发布者切换均通过。
- **全量丢失本地卷的恢复边界。** [恢复切点测试](../crates/simpledb-bin/tests/phase5_cuts.py)中，Strict 的五个切点均无确认写丢失。Balanced 的 `range`、`manifest`、`ack` 三个切点从 S3 单独恢复时，各缺最后 1 笔已确认但尚未发布的写。`published` 切点丢失 0 笔。这符合异步备份的恢复点约束，保留本地卷的冷启结果另计。

### 慢盘、投票与回执

[注入脚本](../crates/simpledb-bin/tests/phase5_read_overlap.py)在一组 M 和一组 D 上进行。一个客户端顺序插入互不重复的键，三个读客户端从三个入口读各自发起前最近一次已确认的键，核实键对应的数值和载荷。每组针对指定 Journal 的同步增加 12 ms，持续 4 秒，核对实际注入记录及 Leader、任期。每组结束后，确认所有副本的 stable 和 applied 都达到指定前缀，并单独等存储与备份工作排空。两种配置各完成四组后，强杀三个进程并核读所有行和回执。

| 配置 | 慢盘位置 | 成功读 / 写 | 提前授权点读 / 轮 | 削减提示条数 | 追平固定前缀 ms |
|---|---|---:|---:|---:|---:|
| 提前探测，完整提示 | D Leader | 429 / 67 | 1 / 1 | 0 | 75.33 |
| 同上 | 单个 D Follower | 2,123 / 312 | 5 / 3 | 0 | 171.76 |
| 同上 | 两个 D Follower | 807 / 134 | 0 / 0 | 0 | 24.16 |
| 同上 | M Leader | 1,916 / 278 | 0 / 0 | 0 | 36.67 |
| 提前探测，限制提示 | D Leader | 389 / 65 | 1 / 1 | 1 | 29.80 |
| 同上 | 单个 D Follower | 1,844 / 282 | 6 / 4 | 5 | 239.24 |
| 同上 | 两个 D Follower | 630 / 111 | 0 / 0 | 0 | 90.16 |
| 同上 | M Leader | 1,920 / 283 | 2 / 2 | 4 | 34.98 |

表内合计 10,058 次读和 1,532 笔写。加上两次初始化写，冷启按键值及回执分别核验 792 和 742 笔。两名 Follower 都被延迟时，两个配置均未触发提前读，只覆盖了正常回退。这里的 M 慢盘表示注入位置，提前发出的仍是 D 证明。本组有后台数据准备负载，仅用于验证正确性。

冻结 D Leader、强杀 M 与 D 共同 Leader 后，多数派能完成新的同键增量。重启后按回执过滤已生效的修改，用读写调用区间验证出合法串行顺序，三个入口读值一致。向两名投票者的 D Journal 注入磁盘写满后，受影响的三个 D 组均停止服务，M 保持独立，观测隔离时间 152.09 ms。5 笔拒绝、2 笔结果未知，其中 1 笔冷启后确认已生效。逐笔与实际行核对一致，恢复后新写成功。故障时必须沿用原事务身份查询结果。

### 回归与实验记录

- **完整工作区。** 最终代码在无并发压测时执行 `RUST_TEST_THREADS=2 cargo test --locked --workspace --no-fail-fast`，853 通过，0 失败，36 默认忽略。另启隔离 MinIO，重跑其中 `native`、`native_archive`、`native_cluster` 的 14 个集成用例，全部通过。仍有 22 个默认忽略用例未专项运行。`test_phase5_paired` 12 个脚本回归通过。改动的 15 个 Rust 文件通过 rustfmt 检查，源码和文档完成静态检查。
- **并行负载下的异常。** 较早的工作区运行分别出现过旧架构 schema 可见性、gRPC 流返回行数断言失败，各自单跑 3 次均通过。与装载和压测同跑时，`stability_chaos_v20` 中两次建表返回 503，日志均报 WAL 提交队列已满。最终单独跑工作区时均未复现，未改动这些路径，不能据此宣称过载问题消失。
- **旧构建准备数据。** 基线镜像使用留存构建。Balanced 装载有 2 次写围栏重试，Strict 有 1 次失去领导权重试，均在其他构建或负载同时运行时发生。最终两套 SF1 各校验完 8 张表共 8,661,245 行，其中 `lineitem` 6,001,215 行。单跑和并发查询各用独立克隆。
- **并行压力诊断。** `loaded` 在第 2 轮关闭新开关的对照组中断。该样本的 600/s 窗口漏发 2,070，随后闭环窗口有 11 笔写请求失败。该组冷启核到 1,296 笔确认写，拒绝后提交 0。连同之前 5 个完整样本共确认 31,877 笔，未发现缺失或部分可见。这个不完整的对照不参与性能中位数。脚本遇到类似失败时会另存 `incomplete`，保留已产出的窗口和核账证据。
- **构建版本。** 上述扩缩、S3 恢复切点、暂停对象存储、`loaded` 先在本轮初版执行。随后校正错过多个 tick 的下一周期边界并增加诊断，重新构建 Release。慢盘表、失效与同卷切换、工作区、14 项集成、后面的实测都使用最终代码。两份 Release 的 SHA-256 前缀分别是 `524bc749d5d9`、`40738ad6c91a`。改造前对照为 `2a1a08073da3`。

### 三节点短测结论

**建议保持默认关闭。** 同一 Release 以 `conditional,guarded,prepare,point,ready,lazy_refresh,seal_notify,read_reply,point_queue` 为对照。列出第一轮三种配置和第二轮已完整结束的候选，第二轮未完成的样本不计。16 客户端，纯读 6 秒，纯写 7 秒，50/50 闭环混合 10 秒。D 刷盘均值为混合窗口全体 D 副本 `Σsync_us / Σflushes`。Leader 依次按 M、D2、D3、D4 记录。

| 配置 | Leader | 纯读 QPS | 纯写 QPS | 混合 QPS | 混合读 / 写 P99 ms | D 刷盘均值 ms | 提前点读 / 首次点读 |
|---|---|---:|---:|---:|---:|---:|---:|
| 对照 | 3/1/3/3 | 9,946 | 972 | 2,305 | 12.50 / 32.83 | 1.37 | 0 / 11,538 |
| 只提前探测 | 3/1/3/3 | 4,252 | 704 | 498 | 155.53 / 404.22 | 6.05 | 79 / 2,509 |
| 提前探测并限制提示 | 1/1/3/3 | 5,923 | 785 | 1,094 | 36.51 / 85.40 | 2.85 | 191 / 5,782 |
| 上一行配置第 2 轮 | 3/1/3/3 | 5,342 | 363 | 1,107 | 31.75 / 95.07 | 2.72 | 207 / 5,543 |

四个完整样本包含预热、纯读写和定速窗口，合计冷启核对 66,689 笔确认写，按行值检查，缺失、部分提交和拒绝后提交均为 0。定速 600/s 与 1,000/s 分别运行 6 秒，对照漏发 1,003 / 2,140，首轮双开漏发 707 / 1,764。闭环退化、定速漏发和刷盘差异都需要保留。新旧构建全关的一轮混合为 1,251 / 1,754 QPS，布局不一致。同一新构建、同开关对照的两轮混合分别为 2,920 / 886 QPS，D 刷盘均值为 1.16 / 3.69 ms。**目前无法把差异归因到开关或证明存在净收益。**

**为何重叠有限。** 单独开启跟踪的 `trace-final` 只截取 5 秒负载窗口。对照的 887 个 D Leader 进度窗口中，458 个受未完成读限制。余下 429 个中，357 个队首为追加应答，34 个为点读，后者 19 个已排队，15 个在写稳期间到达。只对队首按原轮往返和剩余写稳的较小值重算，D 证明加排序 P99 仍是 62.871 ms，1 个队首缺原始应答计 0。候选提前派发并授权 129 / 4,324 个点读，最慢 1% 中命中 2 / 44。107 个计时批次累计重叠 17.845 ms，平均 0.167 ms。这是局部重叠时长，无法直接折算为请求提速。跟踪组另有并行装载，只用于判断覆盖面。

`trace-final` 及跨组 `cross` 分别冷启逐笔核验 6,166 与 1,607 笔回执。跨组组别共 655 笔跨组写，对照与双开各漏发 744、2,412 个计划请求，未达到读写性能要求。下一步应先隔离刷盘抖动，再评估已有证明未完成和追加应答排队这两项限制。不得跨过先到的 Raft 消息。

**结束范围。** 按快速收尾要求停止后续轮次。SF1 完成装载与数据校验，未执行 22 条查询和并发查询，未完成分离读写阶梯、Strict 性能对照及三轮完整验收。功能验证与性能放行分开记录。原始记录在 OrbStack Ubuntu 的 `/var/tmp/simpledb-p5/ready-overlap/`，包括 `idle-workspace.log`、`functional.tsv`、`slow*-tick/results.json`、`trace-final/results.json`、`oltp/results.json` 及各轮请求和核账记录。
