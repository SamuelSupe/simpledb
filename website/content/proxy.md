从 v2.3.0 起，SimpleDB 提供独立的 MySQL v10 协议代理。应用可使用 mysql 命令行、JDBC、mysql2、PyMySQL 等客户端。代理负责转换协议，SQL 语法支持范围请参阅 [SQL 与 JSONB](docs/sql.html)。

## 编译与启动

先按[快速开始](docs/)启动监听 `127.0.0.1:8000` 的单机服务。下列命令需要包含 `simpledb-mysql-proxy` 的 v2.3.0 或更新版本源码。在仓库根目录打开另一个终端，执行以下命令。

```bash
cargo build --release --locked --bin simpledb-mysql-proxy
./target/release/simpledb-mysql-proxy \
  --listen 127.0.0.1:3306 \
  --admin-listen 127.0.0.1:9306 \
  --upstream http://127.0.0.1:8000
```

## 连接 MySQL 客户端

以下示例仅用于本机开发，假设后端使用快速开始中的默认设置。

```bash
mysql -h 127.0.0.1 -P 3306 -u root --protocol=TCP \
  -e "SELECT VERSION(), 1 + 1;"
```

业务端口为 `3306`。管理端口 `9306` 单独提供 `/health`、`/ready` 和 `/metrics`。如果本机端口已被占用，请同步调整代理和客户端的端口。

## 连接原生集群

使用 `--require-native` 可要求上游提供原生集群身份。配置 `--upstream` 指向集群 SQL 服务，并用 `--upstream-tls-ca` 指定上游 CA 文件。交互式事务需要上游会话保持在同一节点。

代理连接时读取 `/v1/identity`，并绑定集群 UUID 和代际。遇到代际变化时，旧连接会断开。对结果未知的写入，应先[查证事务结果](docs/cluster.html#part-10)，再决定是否重试。自 v2.5.0 起，代理默认通过 `Accept: application/x-simpledb-bin` 与兼容服务端协商紧凑二进制响应编码以降低序列化开销，并在错误、多语句脚本或旧版服务端场景下自动回退 JSON。自 v2.5.1 起，连接原生 Multi-Raft 集群时，代理还会后台刷新 `/v1/topology/routes` 路由缓存，将单分区读写、批量插入和延迟 `BEGIN` 交互事务直接路由至目标分区 Raft Leader，并默认启用 `X-DB-No-Receipt: 1` 消除非幂等写入的冗余回执开销。自 v2.5.2 起，代理将所有条件注释（`/*!...*/`）解析与上游 SQL 引擎完全对齐，强制只读账号（`ro_user`）不可被 `START TRANSACTION READ WRITE` 覆盖，为 `COM_STMT_SEND_LONG_DATA` 计入每参数内存开销，并对慢查询日志中的 SQL 字面量归一化脱敏。部署示例见 [Kubernetes 运维](docs/kubernetes.html)。

自 v2.5.5 起，代理与服务端全面升级至 MySQL 8.4 兼容栈（统一汇报 `8.4.4-SimpleDB-...`）：升级为无损 `SDB3`/`SDM2` 二进制响应帧（支持单语句与多语句脚本及 64 MiB `SDQ1` 二进制参数上传），接入真实 AST + Schema-Binder `/v1/prepare`（在预处理阶段即完成 RBAC 与表存在性校验并返回精确 `ColumnDefinition41`），原生兼容未修改的 `mysqldump 8.4.8 --single-transaction`（含视图 `SHOW COLUMNS`/`LOCK TABLES READ`），加固流式 `COM_STMT_FETCH` 游标与原子流式 `LOAD DATA LOCAL INFILE`（支持 `SET`/`@var`/`PARTITION`），支持动态 `SHOW SESSION/GLOBAL VARIABLES` 叠层与精确 `USER()`/`CURRENT_USER()` 主机拆分，并通过结构化 `ErrorBody.kind` 与 `X-SimpleDB-Error-Kind` 响应头驱动故障转移、会话自愈与死锁处理。

自 v2.5.6 起，代理与服务端进一步完成安全与稳定性加固：强制 `COM_PROCESS_KILL` / `KILL` RBAC（只读账号跨主体强杀直接拒绝 `1095`，其余均先经上游鉴权后再断本地连接）；全链路对齐 `NO_BACKSLASH_ESCAPES` 词法切分与多语句变量改写；`SDQ1` 限制参数数量 `<= 65,536` 且 `CELL_WIDE_DECIMAL <= 512` 字节 / 65 位数字；`LOAD DATA LOCAL INFILE` 改为分批增量解析并强制 `net_read_timeout`、回滚优先排空与 `transaction_read_only`；服务端游标引入每连接数量（16）、单连接/全局缓冲内存（64/256 MiB）与独立 120 秒空闲超时（`cursor_idle_timeout_secs`）；上游 `@user_var` 纳入单会话 8 MiB `TenantMemRegistry` 配额；代理透传的 `x-db-client-host` / `x-db-conn-id` 经 `CallerTrust`（mTLS、签名路由、回环、管理员或 `SIMPLEDB_TRUSTED_PROXY_IPS`）校验，且认证启用后 `/v1/metrics` 默认 fail-closed。

自 v2.6.0 起，代理与 SQL 引擎共享统一的零分配 `sql_lex` 词法器，`POST /v1/prepare` 额外返回基于 AST 生成的 `route_template` 供预处理语句直达目标分区 Leader，`/v1/topology/routes` 将单分区直连路由扩展至多类型（`Int64`、`UInt64`、排序规则归一化 `String`、`Bytes`、`Date`、`Timestamp`、`Decimal`、`Bool`）及多列复合分区键（`HASH`、`KEY`、`RANGE`、`RANGE COLUMNS`、`LIST` / `LIST COLUMNS`），同时完整接线 `div_precision_increment`、`ERROR_FOR_DIVISION_BY_ZERO`、`lock_wait_timeout` 与诚实的 `Note(1235)` 告警。
