# 第五阶段联合验收　原生 Multi-Raft

[设计和放行条件](PHASE5_MULTI_RAFT_DESIGN.md) · [建群、备份与恢复](NATIVE_CLUSTER.md) · [部署和升级](NATIVE_OPERATIONS.md)

## 验收范围

测试运行在同一台 Mac 的 OrbStack Ubuntu、Linux arm64、共享虚拟磁盘和回环网络内。每个节点是一个独立 Server 进程，有独立持久目录和节点身份。计时对照、在线伸缩和盘网故障测试按进程限制 cgroup v2。单独的依赖跟踪、恢复和功能复测不计入性能对照。主机和 AZ 标签用于检验放置约束。测试无法验证三个独立物理故障域、真实断电或跨机房尾延迟。用户请求始终走 HTTP。

| 组别 | 协调、数据和备份 | 客户端成功意味着什么 |
|---|---|---|
| A，受管对照 | 3 个融合 Server、3 个 etcd 成员、每个 LS 两个数据副本、`etcd_pending`、独立 MinIO | 受管路径原有同步确认条件成立 |
| B，Balanced | 3 个融合 Server，M 和 3 个 D 各三票，独立 MinIO | 本地集群同步持久化、提交并应用，灾备可落后到最近的全局一致恢复点 |
| C，Strict | 与 B 相同 | 还须取得 S3 已发布的依赖完整证明。S3 故障时禁止降级确认 |

- 对照的副本数、外部组件和写确认路径不同。A 与 B 的差额包含整体架构变化，B 与 C 在同一原生构建上对照。主表固定 `SIMPLEDB_NATIVE_BASELINE=2pc`，单组仍走 1PC，跨组使用普通 2PC。下文另列 Balanced 默认启用 Async Commit 时的复现方法。[原生提交链路](../crates/simpledb-server/src/internal_dist/native.rs)依次收齐预写、推进 TSO 并同步记录 primary 决定。Async Commit 将次级补齐交给后台，仍需等待 primary 的多数派持久化、提交与应用。
- 每 Server 限 4 CPU、6 GiB。保留单查询 64 MiB、租户 256 MiB、30 秒超时和同步写。记录服务器、对象存储及对照组 etcd 进程的 CPU、RSS 和 cgroup 限制。客户端、其它任务和内核争用会影响结果。资源采样间隔 250 ms，峰值为采样值。
- 参考库使用 DuckDB 1.4.3 的 `dbgen(sf=1)` 和 `tpch_queries()`。8 张表共 8,661,245 行，每轮检查主键列、索引、范围摘要、实际分区和统计信息。保留生成器给出的 SQL，按返回顺序逐行逐列比对。整数与定点数精确比对，浮点数允许绝对误差 10⁻⁶ 或相对误差 10⁻⁹ 中较大者。套时为 22 次 HTTP 请求耗时之和，不含建库、装载和核对。
- 在线数据为 100 万行、16 客户端。闭环预热读 4 秒、写 3 秒，再测读 12 秒、写 12 秒、混合 16 秒。定速读 4,000/s 和写 600/s 各 8 秒，混合 1,000/s 持续 15 秒。完整方案另含 30 秒混合与分析并发窗口，本轮未执行。按原在线工具使用不带显式幂等键的请求，另用显式幂等键核验重试与查证。
- 固定数据和请求生成器，冷态副本逐次独立启动。按场景轮换 A/B/C 的顺序。闭环完成量和定速漏发量可变。成功 QPS 按实际完成时间计算。100 ms 准时率以全部计划数为分母，延迟从计划时刻算起，同时保留发送后的 P99。停止发压后排空，冷启动按所有分区的键和值核对每笔写，未知结果按实际是否提交单列。

### 验收构建和执行记录

本次验收使用同一份第五阶段代码，Rust 1.100.1，`aarch64-unknown-linux-gnu`，`--release --locked`。原生构建使用 `--no-default-features`，受管构建保留默认 `managed` 特性。二者共用锁文件。原生正常和构建依赖树去重后 510 行，两次树检查分别覆盖依赖和特性，`ldd`、部署目录和两份树均无 etcd。受管构建仍含 `etcd-client 0.21.1`。

| 构建 | 本轮可执行文件 SHA-256 |
|---|---|
| A | `5f12a10c5027fd8feecebcfec06583d986cf4895a1d4c8fbe60ded2140325427` |
| B、C | `8559396a74aafc0dc5fa464f9979b0f476d5a3b6e64a127d9c79b2d7e2070664` |

- 工作区 `cargo test --workspace --locked --no-fail-fast` 完成 73 个测试目标，825 项通过、0 失败、33 项标记忽略。原生专项回归 57 项通过。单独按 CI 使用独立 MinIO 前缀跑存储、Server 和 Router 集成，12 项通过。测试集存在交叉，不相加。以上计数来自收尾前的完整回归。随后新增的两项测试单独运行，均已通过，新版 CI 完整流程未重跑。
- [提交与重放](../crates/simpledb-consensus/src/tests.rs)把两条普通写和一次增补 learner 的记录放在 Ready、LightReady 的不同边界，分别验证正常完成与应用中断后原盘重开。[异步事务恢复](../crates/simpledb-router/tests/native_archive.rs)实际上传并单独重放三个 D 的完整预写增量，停 M 使发号失败、在 D 上明确回滚，在回滚尚未上传时移除原盘。仅从已发布根恢复后，原有记录仍在，孤立预写没有变为提交。
- 发布构建分别完成 11 组隔离与恢复任务、6 组慢盘和网络任务、21 组 Strict、补票、伸缩和退出任务。另两次专门等待排空到最后一步再观测对象存储阻塞。下文将任务内的故障窗口单独计数。
- 针对原生 Rust 模块和直接投影扫描的格式检查通过。11 份验收 Python 文件的格式和 Ruff 检查、19 份变更脚本的语法检查通过。重新编译的故障注入库与注入时逐字节一致。Clippy 按警告级别完成，13 项既有警告保留，不计为零警告构建。
- 先用同一生成数据制作停机镜像，准备和计时分开。受管 SF1 预装曾遇到 etcd 截止时间和写围栏，按原键续装并仅在装载时使用 2 个写入工作线程。Strict 并发镜像装载也发生原键重试。九份初始镜像均为测试专用，计时阶段每次独立复制卷和对象目录，不把后台工作或上轮增量带到下一份镜像。准备过程中的重试没有计作计时吞吐。

## 三节点短测结果

**功能回归通过，性能未达到放行标准。** 完成 9 次在线读写和 6 次独立 SF1 后，按本轮缩短测试范围的要求结束。以下是已结束窗口的结果。设计第 10.3 节要求的第三轮 SF1、并发窗口和完整单变量对照没有在本轮执行，不给出完整矩阵通过的结论。后文保留完整验收的复现方法。

### 持续读写

三轮轮换顺序为 A/B/C、B/C/A、C/A/B。吞吐、发送后 P99 和准时率取各模式三轮中位数。确认笔数、漏发和异常按三轮累加。漏发指所有定速窗口中未能按计划发出的时隙，含读和写。冷启动核账包含预热写入。

| 模式 | 纯读 QPS | 纯写 QPS | 混合 QPS | 纯读 / 纯写 P99（毫秒） | 混合 1,000/s 准时率 | 定速漏发 | 冷启核对确认写入 |
|---|---:|---:|---:|---:|---:|---:|---:|
| A 受管 | 5,178.46 | 1,171.39 | 1,467.59 | 11.97 / 33.60 | 91.680% | 17,196 | 117,685 |
| B Balanced | 6,320.39 | 483.41 | 760.12 | 7.16 / 162.91 | 53.953% | 21,767 | 72,505 |
| C Strict | 6,114.49 | 175.88 | 297.40 | 6.86 / 291.75 | 27.113% | 57,493 | 28,279 |

累计 218,469 笔确认写入。按分区核对键和值后，缺失、异常行、部分提交和拒绝后生效均为 0。已发送请求失败和结果未知均为 0，采样未发现换主。定速窗口存在漏发，不能用已发送请求的成功率代替准时率。

B 相对 A 的纯读吞吐提高 22.05%，纯写下降 58.73%，混合下降 48.21%。定速混合准时率低 37.727 个百分点。纯写和混合吞吐、写 P99 及准时率超出既定预算。B 的三次纯写实测分别为 392.62、847.27 和 483.41 QPS，每批从 Raft 提议到收齐结果的平均耗时为 13.91、6.69、12.34 毫秒。只推进提交位置的同步写占 D 组 Ready 同步等待累计时间的 41.05%～41.88%。该项包含排队且不同副本可并行，不能直接当作消除等待后的提速比例。所有 HardState 均按原持久化顺序处理。各窗口整机其他负载（含客户端）与虚拟磁盘忙碌率变化显著，这些数据只能定位本机瓶颈。

### TPC-H SF1

| 模式 | 第一轮总耗时（秒） | 第二轮总耗时（秒） | 两轮逐值核对 |
|---|---:|---:|---:|
| A 受管 | 12.845 | 11.108 | 44/44 |
| B Balanced | 11.430 | 13.888 | 44/44 |
| C Strict | 19.325 | 11.935 | 44/44 |

两轮顺序为 A/B/C、B/C/A。6 次运行均通过 22 条原始查询，初始与结束时的分区摘要一致。三个 LS 各有 2,887,169、2,886,839、2,887,237 行。第二轮 A 的尾段与收尾回归编译重叠，A/B 耗时方向也发生变化，无法据此认定存在稳定提速。

## 故障、恢复与确认边界

### 运行时依赖

在 9 组独立跟踪中，SQL 和冷启动、GC、运维、五节点单数据组入口各测两种模式，再测四次全毁恢复。共记录 13,295 次 IPv4/IPv6 连接尝试，非回环地址 0 次，端口 2379、2380 或 53 共 0 次。元数据和数据日志分别观察到 10,286 和 14,285 次 `fdatasync` 调用。次数只证明走过这些调用，持久性另用故障和重放验证。

### 仅凭 S3 恢复

在[全毁演练](../crates/simpledb-bin/tests/native_restore.py)中，独立客户端先记录提交水位和回执。源节点停止后移除三份数据卷、旧配置和内部密钥，检查根和依赖，以新的身份重建。计时从故障后的恢复准备开始，到后继集群完成就绪检查并建立绑定连接，包含本地删卷、清单检查和进程启动。样本只有小型事务，启用了系统调用跟踪，未包含真实故障发现、外部隔离和大库下载时间。

| 模式 | 退出方式 | 末笔有成功响应 | 末笔恢复可见 | 已确认丢失 | 原客户端未决 | 重建至连接（秒） |
| --- | --- | --- | --- | --- | --- | --- |
| Balanced | 突然全毁 | 是 | 否 | 1 | 0 | 6.687 |
| Balanced | 计划退役 | 是 | 是 | 0 | 0 | 5.682 |
| Strict | 突然全毁 | 否 | 否 | 0 | 1 | 5.596 |
| Strict | 计划退役 | 是 | 是 | 0 | 0 | 6.040 |

突然全毁前特意阻断末笔的对象发布。Balanced 只保证已发布的全局截点，故障期间可能丢失更多未覆盖写入。Strict 的未决请求没有进入本次重建的可见数据，旧代查证保持 `unknown`，不能据此自动重发。计划退役记录和原键回执在后继代可只读复查。Python、Rust、Go、Java、TypeScript 客户端均实际切换源与目标，校验拒绝旧代变更和旧回执不推进新代水位。

另用[发布边界演练](../crates/simpledb-bin/tests/phase5_cuts.py)拦截真实对象请求，每个位置新建集群并只从封定根恢复。表中每格依次为**原客户端成功 / 恢复可见**。

| 销毁位置 | Balanced | Strict |
| --- | --- | --- |
| 增量段尚未写完 | 是 / 否 | 否 / 否 |
| 新根尚未替换 | 是 / 否 | 否 / 否 |
| 仅预写已被根引用 | 无此路径 | 否 / 否 |
| 根已生效、发布者未收到响应 | 是 / 是 | 否 / 是 |
| 客户端已获成功，立即销毁 | 是 / 否 | 是 / 是 |

两种模式还分别在空库首次发布时中断并重新引导。根已生效但确认丢失时，Strict 恢复可见的结果属于客户端未知，不能算重复提交。故意损坏该根所指清单后两种模式均拒绝恢复。Strict 仅预写场景报告 1 笔待决事务，缺少不可逆决定时未对外提交。

### 慢盘、失去持久化能力和网络隔离

每种模式运行 35 档延迟和 1 次空间耗尽，每档发 3 笔写，公共盘场景先发一笔确保实际命中 D 通道。配置梯度为 350、900、1,200、1,400、1,600、2,200 和 2,400 ms。表中“变更”按故障前后 Leader 或任期发生变化的窗口数统计，单个窗口可能含多次选举。“恢复”是解除注入至探测强读成功的间隔，含必要的重启与重试。

| 模式 | 注入范围 | 成功 | 明确拒绝 | 结果未知 | M 变更 | D 变更 | 最慢恢复（ms） |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Balanced | 单个 D 跟随者 | 21 | 0 | 0 | 0 | 0 | 25.98 |
| Balanced | D Leader | 17 | 4 | 0 | 0 | 2 | 54.27 |
| Balanced | D 两票 | 21 | 0 | 0 | 0 | 0 | 76.71 |
| Balanced | M 与 D 共用设备 | 19 | 2 | 0 | 0 | 1 | 2458.92 |
| Balanced | 仅 M | 21 | 0 | 0 | 0 | 0 | 2435.49 |
| Balanced | D 空间耗尽 | 0 | 3 | 0 | 1 | 1 | 2615.79 |
| Strict | 单个 D 跟随者 | 21 | 0 | 0 | 0 | 0 | 17.40 |
| Strict | D Leader | 21 | 0 | 0 | 0 | 0 | 763.12 |
| Strict | D 两票 | 21 | 0 | 0 | 0 | 0 | 97.44 |
| Strict | M 与 D 共用设备 | 21 | 0 | 0 | 0 | 0 | 2457.85 |
| Strict | 仅 M | 21 | 0 | 0 | 0 | 0 | 289.25 |
| Strict | D 空间耗尽 | 0 | 2 | 1 | 1 | 1 | 2456.73 |

- Balanced 原盘冷启用时 2.117 秒。成功 99 笔，没有未决结果，合计可见 99 笔。另在 3 个 D 共用日志的两台进程上注入空间耗尽，62.88 ms 内观测到六个 D 副本均隔离，M 仍可用。此时明确拒绝 6 笔，未知 1 笔中 0 笔最终可见。
- Strict 原盘冷启用时 2.463 秒。成功 105 笔，未知 1 笔中 0 笔最终可见，合计可见 105 笔。另在 3 个 D 共用日志的两台进程上注入空间耗尽，57.17 ms 内观测到六个 D 副本均隔离，M 仍可用。此时明确拒绝 6 笔，未知 1 笔中 0 笔最终可见。

两票慢盘仍可能在持久化完成后成功。检查依据包括延迟实际命中记录、响应时间、可见性和原盘冷启后的完整行集。日志设备恢复后，已经隔离的通道需重启再接受工作。M 单独慢盘与同一设备上的 M、D 一起停顿分别计数。

以下故障均作用于目标 D Leader，强停用例还要求它同时担任 M Leader。双向或单向隔离同时读取实际丢包计数。从隔离生效起分别记录选举时间、幸存入口首次强读成功和随后首笔写成功。写探测开始在读恢复之后，因此两者不可相加。每个并发单键历史通过按真实先后约束的串行顺序搜索，并在冷启动后复核。

| 模式 | 故障 | 丢包 | 选举（ms） | 读恢复（ms） | 写恢复（ms） | 成功写 | 未知写 | 其中最终提交 | 成功读 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Balanced | 双向隔离 | 982 | 2473.8 | 2479.79 | 12002.99 | 3 | 1 | 0 | 9 |
| Balanced | 隔离入站 | 739 | 2373.47 | 2377.63 | 4067.26 | 3 | 1 | 0 | 9 |
| Balanced | 隔离出站 | 564 | 2470.01 | 2484.65 | 2500.61 | 3 | 1 | 0 | 7 |
| Balanced | 暂停进程 | — | 2121.92 | 2136.62 | 2152.7 | 3 | 0 | 0 | 7 |
| Balanced | 强停进程 | — | 2498.09 | 2505.36 | 2515.59 | 2 | 0 | 0 | 7 |
| Strict | 双向隔离 | 1557 | 2026.85 | 6234.86 | 6341.5 | 3 | 2 | 0 | 9 |
| Strict | 隔离入站 | 543 | 2271.13 | 2280.19 | 2458.41 | 3 | 0 | 0 | 7 |
| Strict | 隔离出站 | 1046 | 1988.06 | 1994.59 | 6113.37 | 3 | 1 | 0 | 9 |
| Strict | 暂停进程 | — | 2483.59 | 2490.59 | 6358.27 | 3 | 0 | 0 | 9 |
| Strict | 强停进程 | — | 4581.82 | 4592.11 | 4782.17 | 3 | 0 | 0 | 7 |

**要区分选举和业务恢复。** 本轮 Balanced 双向隔离后，2.47 秒观察到新主，2.48 秒读成功，12.00 秒才有新的同键更新成功。客户端历史中一笔隔离前发出的更新在 11.99 秒后返回 1180，另有锁等待超时与写冲突。首笔新写的耗时包括探测重试和锁等待。[原生写入协调器](../crates/simpledb-router/src/native/store.rs)为一轮提交设置 12 秒总预算。上述时间线提示旧请求占用锁可能延长恢复期，单次演练不足以把差额完全归因于锁。故障恢复目标应分别观察选举、可读和同键可写。不能在确认提交状态前直接重放变更。

### 验收中修复的问题

| 场景 | 修复和复验 |
|---|---|
| Strict 根已覆盖上一笔，部分 D 还未安装可见位置 | [读屏障与点查](../crates/simpledb-server/src/native/data.rs)同时核对读保护和待发布版本。[迟到的副本](../crates/simpledb-storage/src/engine/native/tests.rs)与[跨入口读](../crates/simpledb-router/tests/native_archive.rs)都验证了旧值不能冒充已覆盖的值。另单独复现过测试仅凭 `lsn > visible_lsn` 错认上一笔的情况。[断流脚本](../crates/simpledb-bin/tests/native_strict.py)改为三组都已覆盖前一笔、且对应同一新提交，再检查查证、重试、强读及流式响应 |
| 建群或冷启后第一条 DDL 遇到读者回收，最终提交响应不确定 | [DDL 协调](../crates/simpledb-server/src/native/ddl.rs)对同一操作有限重试。完成响应丢失时，按原操作、屏障和确切决定做多数派查证。两种模式均在原盘冷启后立即执行 DDL |
| 共享 Raft 日志同步失败 | [同步队列](../crates/simpledb-consensus/src/disk/sync.rs)把追加、初始化和清理纳入同一日志通道的错误处理。底层同步异常使本通道永久停用，唤醒等待者，未发起新写的组同样退出服务。验证当前、排队和后续请求及独立 M 通道，再做真实进程冷启 |
| 原 M Leader 在扩容时已换主，缩容只检查内存中的发布证明 | [签发前](../crates/simpledb-server/src/native/membership/control.rs)重新核对 S3 活动根与接任发布者，[M 应用时](../crates/simpledb-catalog/src/native/membership.rs)拒绝过期授权和跨任期结果。两种模式均在全部换票结束后实际观测到 `Finalizing` 与 `object store pending`，无停机凭证。恢复 MinIO 后完成、冷启、核账和退役 |
| 失票测试给未分区表写入，目标行仍有两票 | 原场景打断 D2 的补副本，取证发现普通表落在仍有两票的 D4。改为显式范围分区，并用 `SHOW PARTITIONS` 核实目标行在 `ls-0`。分开构造仅 M 或仅 D2 缺多数派的场景，直接核对旧投票配置、应用位置、请求结果和冷启后的原键回放 |
| 大规模扫描、跨组 Join、重复读取冷 SST | [原生压实](../crates/simpledb-storage/src/engine/native/compact.rs)保留各版本，重验输入摘要后原子切换。副本按已校验的检查点预热共享缓存。[投影 Join 页](../crates/simpledb-sql/src/dist_cell/join/direct.rs)限制内存和并发，空页仍推进游标。深层分布式 Join 的大异步状态改为局部堆分配，在默认线程栈上回归 |

以上包含验收期间遇到的真实实现缺陷和测试触发条件错误。前期构建用于定位问题，正式数据按上文列出的构建摘要和独立运行记录统计。

## 复现方法

所有命令在 OrbStack Ubuntu 仓库根目录执行。需要 Rust 工具链、protoc、Python 3.11 以上、DuckDB 1.4.3 及其 TPC-H 扩展，另备专用 MinIO 和受管对照所用的 etcd。将 `MINIO`、`ETCD` 设为可执行文件绝对路径。`WORK` 是测试专属空目录，需为多个离线副本预留空间。原生构建与受管构建使用不同目标目录。

```sh
set -eu
umask 077
T=crates/simpledb-bin/tests
export PYTHONDONTWRITEBYTECODE=1 TMPDIR="$WORK"
cargo build --locked --release -p simpledb-bin --no-default-features --bin simpledb --target-dir "$WORK/native"
cargo build --locked --release -p simpledb-bin --bin simpledb --target-dir "$WORK/control"
NATIVE="$WORK/native/release/simpledb"
CONTROL="$WORK/control/release/simpledb"
cargo tree --locked -p simpledb-bin --no-default-features -e normal,build,features >"$WORK/native-tree"
if grep -i etcd "$WORK/native-tree" || grep -ri etcd deploy/native; then exit 1; fi
sha256sum "$NATIVE" "$CONTROL"
```

预先准备独占的 cgroup v2 子目录，`SIMPLEDB_TEST_CGROUP` 为不带末尾节点数字的绝对路径前缀。后缀 1 至 5 的每个组均设置 `cpu.max=400000 100000` 和 `memory.max=6442450944`，授权测试用户将自有子进程加入对应的 `cgroup.procs`。仅测三节点时只需 1 至 3。`SIMPLEDB_CGROUP_JOIN` 可指向受限的本地启动器，由它检查传入的专用组名、写入自身 PID 并执行余下的命令。不要给 MinIO 或 etcd 套上单个 Server 的 cgroup。

```sh
compare() {
  python3 "$T/phase5_compare.py" "$@" --base "$WORK/images" \
    --control "$CONTROL" --native "$NATIVE" --minio "$MINIO" --etcd "$ETCD"
}
compare prepare
compare run --output "$WORK/comparison"
```

[对照工具](../crates/simpledb-bin/tests/phase5_compare.py)在 `prepare` 阶段生成只读参考、九份离线初始镜像和各自的装载日志。`run` 强制使用新目录，逐次复制数据库卷及配套对象目录。不要并行启动同一集群的两个副本。可在另一个输出目录按同样的初始镜像重跑。`results.json` 保存各轮指标、成对差异和判据。[汇总器](../crates/simpledb-bin/tests/phase5_summary.py)遇到缺失证据或核账错误直接报错，超出性能预算或方向不稳定写出结果后以 2 退出。子进程失败时，工具将名称和退出码记录到 `failures.tsv`，检查专用 cgroup 已经排空后才启动下一份独立副本。保留失败记录和独立复跑结果。

### 专项演练

[临时 S3 启动器](../crates/simpledb-bin/tests/phase5_s3.py)只监听回环地址，创建专用测试前缀和临时凭据，在子命令退出后关闭 MinIO。使用同一个 `P5_S3_DIR` 重启离线测试卷时，必须保留配套的对象目录和测试标记。下列故障脚本会暂停或终止它们启动的进程。全毁演练会移除自建的源卷。不得指向真实服务。

```sh
export MINIO
python3 sdks/prepare_native_restore.py "$WORK/clients"
private_s3() {
  python3 "$T/phase5_s3.py" python3 -u "$T/$1.py" "$NATIVE" "${@:2}"
}
private_s3 native_restore --clients "$WORK/clients"
for mode in balanced strict; do
  SIMPLEDB_TEST_MODE="$mode" private_s3 native_cluster
  private_s3 phase5_gc --mode "$mode"
  private_s3 phase5_cuts --mode "$mode"
  private_s3 native_maintenance --groups 3 --missing --mode "$mode"
  private_s3 native_scale --groups 1 --mode "$mode"
  private_s3 phase5_online --mode "$mode"
done
```

网络与持久化故障仅在专用 Linux network namespace 执行。先启用其中的回环接口，确认没有其它网卡。网络用例需要 cgroup v2 与 nftables，使用独立计数器确认真实丢包。持久化用例仅在测试 Server 子进程内加载 [phase5_disk.c](../crates/simpledb-bin/tests/phase5_disk.c)，只匹配其专用目录的 Raft 日志。在同步调用前延迟或注入 `ENOSPC`。成功路径仍实际执行系统调用。不能将其解释为真实介质掉电。

```sh
cc -O2 -Wall -Wextra -Werror -fPIC -shared -o "$WORK/disk.so" "$T/phase5_disk.c"
for mode in balanced strict; do
  private_s3 phase5_faults --mode "$mode" --disk "$WORK/disk.so" \
    --cases follower leader majority shared meta full lane
  private_s3 phase5_faults --mode "$mode" --cases both in out freeze kill
done
```

### 隔离环境中的运行时依赖检查

下面的 Bash 函数为每项测试新建仅含回环接口的网络命名空间。要求 Linux 的 `unshare`、`setpriv`、`nft`、`strace` 及临时命名空间的管理权限。先按上文编译所有客户端，确保运行时在 `PATH` 内。对数据库和测试客户端进程树记录 `connect` 与 `fdatasync`，不跟踪网络负载。测试结束后命名空间随进程退出一起销毁。此验证独立于计时对照。

```bash
audit_native() {
  local log="$WORK/$1.trace" mode="$2" test_file="$3"
  shift 3
  test ! -e "$log" || return 1
  sudo -n unshare --net -- setpriv --reuid="$(id -u)" --regid="$(id -g)" --init-groups \
    env HOME="$HOME" PATH="$PATH" MINIO="$MINIO" TMPDIR="$WORK" \
    SIMPLEDB_TEST_MODE="$mode" PYTHONDONTWRITEBYTECODE=1 RUST_LOG=warn bash -ec '
      sudo -n ip link set dev lo up
      sudo -n nft add table inet p5closed
      sudo -n nft "add chain inet p5closed out { type filter hook output priority 0; policy accept; }"
      sudo -n nft "add rule inet p5closed out tcp dport { 2379, 2380 } counter reject"
      file=$1
      shift
      python3 "$file" strace -f -yy -qq -e trace=connect,fdatasync -o "$1" python3 -u "${@:2}"
      sudo -n nft list table inet p5closed
    ' bash "$T/phase5_s3.py" "$log" "$T/$test_file.py" "$NATIVE" "$@"
  grep -aq ' connect(.*sa_family=AF_INET' "$log"
  if grep -a ' connect(.*sa_family=AF_INET' "$log" | grep -avE '"(::ffff:)?127[.]0[.]0[.]1"'; then return 1; fi
  if grep -aE 'sin6?_port=htons\((2379|2380|53)\)' "$log"; then return 1; fi
  grep -acE ' fdatasync\(.*[/]meta/.*[.]raftlog' "$log"
  grep -acE ' fdatasync\(.*[/]data/.*[.]raftlog' "$log"
}
for mode in balanced strict; do
  audit_native "sql-$mode" "$mode" native_cluster
  audit_native "gc-$mode" "$mode" phase5_gc --mode "$mode"
  audit_native "admin-$mode" "$mode" native_maintenance --groups 3 --mode "$mode" --missing
  audit_native "remote-$mode" "$mode" native_scale --groups 1 --mode "$mode"
done
audit_native restore balanced native_restore --clients "$WORK/clients"
```

### 固定请求、发布证明和弹性

以下示例使用 `compare prepare` 生成的停机副本。每组对照都重新复制两份目录。`--trace` 为每次 HTTP 请求生成独立的追踪标识，用服务端返回的提交时间戳、事务阶段位置、目标代际和已发布的清单摘要逐笔关联。只在专项测试打开调试事件，主表不计追踪开销。费用参数是算例，单位为每千次请求的假定价格。

```sh
trace_case() {
  local label="$1" kind="$2" mode="$3" variant="$4"
  local work="$WORK/$label"
  mkdir -m 700 "$work"
  cp -a --reflink=auto "$WORK/images/oltp-$kind" "$work/data"
  cp -a --reflink=auto "$WORK/images/oltp-$kind-s3" "$work/s3"
  P5_S3_DIR="$work/s3" SIMPLEDB_NATIVE_BASELINE="$variant" \
    RUST_LOG=warn,simpledb::protection=debug,simpledb::scheduling=debug \
    private_s3 phase5_matrix oltp --mode "$mode" --volume "$work/data" \
      --output "$work/result" --no-idempotency --trace --cross-every 5 \
      --windows 'read:0:#800,write:0:#320,mixed:0:#480'
  python3 "$T/phase5_protection.py" "$work/result" \
    --put-per-1000 0.005 --get-per-1000 0.0004
}
trace_case control B balanced 2pc
for option in clock reader read round write sync immediate broadcast separate_point; do
  trace_case "$option" B balanced "2pc,$option"
done
trace_case async B balanced ''
trace_case strict-merged C strict 2pc
trace_case strict-single C strict 2pc,strict
```

- 将 `--no-idempotency` 换成 `--receipts` 测显式幂等键。默认请求仍有服务端生成的事务回执。客户端显式键的归属固定，跨组比例可能高于跨分区 SQL 占比。普通 2PC 与 Async Commit 按实际决定分类。
- 健康对象存储专项使用 `write:150:15,mixed:300:20,write:0:10,mixed:0:10`。`proof-join.json` 保留逐笔映射。`protection.json` 包含确认到被保护的分布、发布批量、最差组积压和请求成本。零延迟代表 HTTP 应答到达时已受保护。
- `phase5_matrix.py` 的 `seed`、`prepare` 与 `oltp`、`sf1` 都接受 `--nodes N --groups G --partitions G`。固定 `G=12` 改变 `N` 时，分别创建初始卷。对同一组镜像执行固定请求和定速梯度，使用 `phase5_summary.py --out 文件 结果目录…` 提取每个点。在线伸缩脚本记录每次变更前后的复制字节、CPU 秒、各节点匿名内存与请求结果。
- `phase5_pressure.py` 使用仍有未合并 L0 的专用 SF1 卷，参数为 `"$NATIVE" --volume 数据卷 --output 新目录 --reference 参考目录`，同时指定对应的 `P5_S3_DIR`。若没有实际观察到合并、复制和查询重叠，不能计作联合压力证据。准备镜像时可在压实上线前留存已校验的停机副本。
