# SimpleDB 使用说明文档

**中文版** | [English](USER_GUIDE_EN.md)

> **SimpleDB v2.0** 是一款基于 Rust（Edition 2024）构建的云原生多租户分布式 OLTP SQL 数据库，底层以对象存储（S3 / GCS / Azure / OSS / R2 / 本地文件系统 / 内存，经由 Apache OpenDAL）作为统一持久层，原生支持**水平分区表（HASH / KEY / RANGE）、跨 Cell Percolator 2PC 与 1-RTT Async Commit 强一致事务、全局二级/唯一索引、透明分布式 SQL 聚合与 Join**，以及读写分离、毫秒级 etcd v3 / 对象存储 Lease 自动选主、JSONB 倒排索引、时间点恢复（PITR）、在线租户迁移与多语言零依赖 SDK。

---

## 目录

1. [系统架构与核心概念](#1-系统架构与核心概念)
2. [环境准备与编译构建](#2-环境准备与编译构建)
3. [快速上手（30 秒本地体验）](#3-快速上手30-秒本地体验)
4. [集群部署与高可用（HA / etcd / mTLS）](#4-集群部署与高可用ha--etcd--mtls)
5. [SQL 功能与高级特性指南](#5-sql-功能与高级特性指南)
6. [HTTP/JSON 协议与完整 API 参考](#6-httpjson-协议与完整-api-参考)
7. [命令行工具与备份恢复（CLI / PITR / 迁移）](#7-命令行工具与备份恢复cli--pitr--迁移)
8. [多语言 SDK 与 ORM Adapter](#8-多语言-sdk-与-orm-adapter)
9. [可观测性、安全运维与性能基准](#9-可观测性安全运维与性能基准)
10. [分布式分区表、跨分片 2PC 事务与全局 SQL（v2.0）](#10-分布式分区表跨分片-2pc-事务与全局-sqlv20)

---

## 1. 系统架构与核心概念

```mermaid
flowchart LR
    Client["App / SDK / simpledb-cli"] -->|HTTP/1.1 & HTTP/2 + TLS/mTLS| Router["simpledb router\n读写分离 / RYW / 多 Cell 路由"]
    Router -->|写流量 & 事务| Primary["simpledb primary\nMVCC / WAL / Compaction"]
    Router -->|只读流量 + Min-LSN| Replica1["simpledb replica 1\n只读节点 + L1/L2 缓存"]
    Router -->|只读流量 + Min-LSN| Replica2["simpledb replica 2\n只读节点 + L1/L2 缓存"]
    Primary -->|SSE 实时 WAL 流| Replica1
    Primary -->|SSE 实时 WAL 流| Replica2
    Primary -->|WAL / SSTable / Manifest| S3["Object Storage\n(S3 / file:// / memory://)"]
    Replica1 -->|SSTable / WAL 回源| S3
    Replica2 -->|SSTable / WAL 回源| S3
    Primary <-->|Lease / Epoch / Manifest CAS| Coord["协调器\n(ObjectStore 或 etcd v3)"]
    Replica1 -.->|Watch 选主 & 热升主| Coord
    Router -.->|Watch 拓扑切换| Coord
```

### 核心组件角色

| 组件 | 职责 |
|---|---|
| **`simpledb primary`** | 负责写入、MVCC 事务、行锁/死锁检测、Group Commit、WAL 落盘、MemTable 刷盘、Compaction 与 SSE 复制流推送。 |
| **`simpledb replica`** | 只读副本节点，通过 SSE 实时接收 Primary 的已持久化 WAL 并按需回源对象存储 SSTable；开启 `--auto-promote` 时可在 Primary 宕机后自动抢占租约热升主。 |
| **`simpledb router`** | 无状态代理层，提供动态热加载拓扑、基于 SQL 语义与 `X-DB-Min-LSN` / `X-DB-As-Of-LSN` 的因果读写分离、以及多 Cell 租户路由。 |
| **`simpledb standalone`** | 单进程开发/测试模式，内置 1 Primary + N Replicas + 1 Router，一条命令即可启动完整读写分离集群。 |
| **协调器（Coordinator）** | 支持零外部依赖的 `object-store` 模式，也支持 `etcd`（`full` 全量元数据+租约 / `lease-only` 仅租约）实现毫秒级 Watch 选主与严格线性一致围栏。 |

### 存储 URI 规范（`--storage`）

| URI 格式 | 说明 | 相关环境变量 |
|---|---|---|
| `memory://` | 纯内存存储（适用于开发与基准测试） | 无 |
| `file:///path/to/dir` | 本地文件系统模拟对象存储，需支持文件与目录的 `fsync`。原子写入后若父目录同步失败，即使文件已可见也会返回存储错误。 | 无 |
| `s3://bucket/prefix` | AWS S3 或兼容 S3 协议对象存储（如 MinIO / R2） | `AWS_REGION`（默认 `us-east-1`）、`AWS_ENDPOINT_URL`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`S3_VIRTUAL_HOST_STYLE=1` |

---

## 2. 环境准备与编译构建

### 依赖要求

- **Rust 工具链**：支持 Rust Edition 2024（建议使用最新 stable toolchain）
- **Protocol Buffers 编译器（`protoc`）**：默认启用 `etcd` 特性时，`etcd-client` 编译期需要 `protoc`（macOS 可执行 `brew install protobuf`，Ubuntu/Debian 可执行 `apt install protobuf-compiler`）

### 编译发布版本

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb

# 编译服务端 (simpledb) 与客户端工具 (simpledb-cli)
cargo build --release --bin simpledb --bin simpledb-cli

# 查看生成的可执行文件
ls -lh target/release/simpledb target/release/simpledb-cli
```

如果仅需对象存储模式、无需 etcd 依赖，可按如下方式验证存储层纯对象存储构建：

```bash
cargo check -p simpledb-storage --no-default-features
```

---

## 3. 快速上手（30 秒本地体验）

### 第一步：启动内置读写分离集群（`standalone`）

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo \
  --replicas 2
```

该命令会在单进程内拉起 1 个 Primary、2 个 Replicas 和 1 个监听在 `127.0.0.1:8000` 的 Router。

> 注意：若使用 `--storage memory://` 运行 `standalone`，必须显式传入 `--replicas 0`（内存存储无法在多节点间共享）；需要多副本体验请使用 `file:///...` 或 `s3://...` 等共享存储 URI。使用 `--config` 搭配 `--ha-enabled` / `--auto-promote` / `--lease-ttl-ms` 时，CLI 参数会按字段合并覆盖配置文件中的 `ha` 段，不会丢弃其它字段。

### 第二步：使用交互式 CLI 连接与查询

新开一个终端窗口：

```bash
./target/release/simpledb-cli repl --url http://127.0.0.1:8000
```

在 REPL 中可直接执行 SQL 与内置命令（`\begin`、`\commit`、`\rollback`、`\tenant <slug>`、`\health`、`\quit`）：

```sql
CREATE TABLE users (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(64) NOT NULL,
  profile JSON NOT NULL
);

CREATE INDEX idx_profile ON users (profile) USING INVERTED;

INSERT INTO users (name, profile) VALUES
  ('Alice', '{"city":"Shanghai","tier":"vip","tags":["rust","oltp"]}'),
  ('Bob',   '{"city":"Tokyo","tier":"pro","tags":["go","cloud"]}');

-- 写入后自动携带 X-DB-Min-LSN 因果路由到已追平的 Replica
SELECT id, name, profile->>'$.city' AS city
FROM users
WHERE profile->>'$.city' = 'Shanghai';
```

单条非交互式执行：

```bash
./target/release/simpledb-cli exec \
  --url http://127.0.0.1:8000 \
  "SELECT COUNT(*) AS total FROM users"
```

也可以在浏览器直接打开交互式 OpenAPI 3.1 接口文档：`http://127.0.0.1:8000/v1/docs`。

---

## 4. 集群部署与高可用（HA / etcd / mTLS）

### 4.1 独立多节点部署（Primary + Replicas + Router）

```bash
# 1. 启动 Primary（监听 8080）
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-cluster \
  --cache-dir /tmp/simpledb-cache-p \
  --group-commit-ms 5 \
  --auth-enabled \
  --admin-token my-secret-admin-token

# 2. 启动 Replica 1（监听 8081）
./target/release/simpledb replica \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-cluster \
  --cache-dir /tmp/simpledb-cache-r1 \
  --primary-url http://127.0.0.1:8080 \
  --auth-enabled \
  --admin-token my-secret-admin-token

# 3. 启动 Router（监听 8000，对外统一入口）
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8080 \
  --replicas http://127.0.0.1:8081 \
  --admin-token my-secret-admin-token
```

> **S3 存储示例**：将 `--storage` 替换为 `s3://my-bucket/simpledb/cell-1`，并导出 `AWS_REGION`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`（使用 MinIO/R2 时额外设置 `AWS_ENDPOINT_URL`）。

### 4.2 自动选主与故障切换（HA）

SimpleDB 提供两种高可用协调后端：

#### 模式 A：基于 etcd v3 的毫秒级 Watch HA（推荐生产使用）

支持 `--etcd-mode full`（Manifest、WAL 索引、Epoch 围栏与租约全由 etcd 线性化管理）与 `--etcd-mode lease-only`（仅租约与选主走 etcd，元数据保留在对象存储）。

下例沿用同步对象持久化。如需让多数派持久化后即可确认小批次写入，请先查阅[三副本 WAL 原型](#三副本-wal-原型)的部署条件和恢复限制。

```bash
# 1. 启动 Primary（开启 HA + etcd full 模式）
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --storage s3://my-bucket/cell-1 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --etcd-mode full \
  --ha-enabled \
  --node-id node-a \
  --advertise-url http://127.0.0.1:8080 \
  --lease-ttl-ms 3000 \
  --router-url http://127.0.0.1:8000 \
  --router-admin-token my-secret-admin-token \
  --admin-token my-secret-admin-token

# 2. 启动 Standby Replica（开启 --auto-promote 自动热升主）
./target/release/simpledb replica \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage s3://my-bucket/cell-1 \
  --primary-url http://127.0.0.1:8080 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --etcd-mode full \
  --ha-enabled \
  --auto-promote \
  --node-id node-b \
  --advertise-url http://127.0.0.1:8081 \
  --lease-ttl-ms 3000 \
  --router-url http://127.0.0.1:8000 \
  --router-admin-token my-secret-admin-token \
  --admin-token my-secret-admin-token

# 3. 启动 Router（同步接入 etcd Watch 自动感知新主切换）
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8080 \
  --replicas http://127.0.0.1:8081 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --admin-token my-secret-admin-token
```

etcd 鉴权与 TLS 参数（均支持 CLI 与环境变量）：
- `--etcd-endpoints`（环境变量 `SIMPLEDB_ETCD_ENDPOINTS`，逗号分隔多节点）
- `--etcd-username`、`--etcd-password`（环境变量 `SIMPLEDB_ETCD_PASSWORD`）
- `--etcd-ca-cert`、`--etcd-client-cert`、`--etcd-client-key`

#### 模式 B：零外部协调器 ObjectStore Lease HA

无需部署 etcd，只需保持默认 `--coord-backend object-store`，为 Primary 与 Replica 开启 `--ha-enabled`（Standby 附加 `--auto-promote`），并为 Router 指定 `--ha-storage <同源 storage URI>` 即可基于对象存储条件写实现时钟漂移安全选主。

### 4.3 从 ObjectStore 无损迁移至 etcd（`coord-bootstrap`）

已运行在纯对象存储模式的集群，可在停写窗口执行元数据引导命令，**零对象拷贝**将现有 Manifest、WAL 历史与 HA Term 批量注册进 etcd：

```bash
./target/release/simpledb coord-bootstrap \
  --storage s3://my-bucket/cell-1 \
  --cell-id cell-1 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb
```

若需覆盖重建已有 etcd 前缀，附加 `--force`（会先安全清空目标前缀再执行幂等批量导入）。

### 4.4 TLS 1.3 与 mTLS 双向认证

所有节点均原生支持 `rustls` TLS 1.3 与客户端证书校验（mTLS）：

- **服务端监听证书**（`primary` / `replica` / `router` / `standalone`）：
  - `--tls-cert /path/to/server.crt`
  - `--tls-key /path/to/server.key`
  - `--tls-client-ca /path/to/ca.crt`（提供该参数即强制校验客户端证书）
- **集群内部上游通信证书**（`replica` 连 Primary、`router` 连上游节点、`simpledb-cli` 连 Router）：
  - `--tls-ca /path/to/ca.crt`
  - `--tls-client-cert /path/to/client.crt`
  - `--tls-client-key /path/to/client.key`

### 4.5 Kubernetes 部署（纯 S3 / S3 + etcd 双方案）

仓库根目录提供了多阶段 [Dockerfile](../Dockerfile)，并在 [deploy/k8s/](../deploy/k8s/README.md) 中提供基于 Kustomize 的两套生产级 K8s 部署方案：

- **纯 S3 方案（零外部协调器）**：`kubectl apply -k deploy/k8s/overlays/s3-only`
- **S3 + etcd v3 方案（毫秒级 Watch HA，推荐生产）**：`kubectl apply -k deploy/k8s/overlays/s3-etcd`

完整选型对比、AWS EKS IRSA / MinIO 接入、滚动升级与无损迁移步骤请参见 [deploy/k8s/README.md](../deploy/k8s/README.md)。

---

## 5. SQL 功能与高级特性指南

SimpleDB 兼容 MySQL 常用 SQL 语法，支持以下核心能力：

### 5.1 表定义、约束与大小写不敏感 Collation

```sql
CREATE TABLE departments (
  id BIGINT PRIMARY KEY,
  code VARCHAR(32) COLLATE utf8mb4_general_ci UNIQUE NOT NULL
);

CREATE TABLE employees (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  dept_id BIGINT NOT NULL,
  email VARCHAR(128) COLLATE utf8mb4_unicode_ci UNIQUE NOT NULL,
  salary DECIMAL(12, 2) NOT NULL CHECK (salary > 0),
  FOREIGN KEY (dept_id) REFERENCES departments(id) ON DELETE CASCADE ON UPDATE RESTRICT
);
```

- 支持 `CHECK` 约束与外键 `RESTRICT` / `NO ACTION` / `CASCADE` / `SET NULL` 递归级联。
- 支持 `utf8mb4_bin`、`utf8mb4_general_ci`、`utf8mb4_unicode_ci` 与查询内显式 `COLLATE`。

新建表的文本和枚举列默认使用 MySQL 5.7 的 `utf8mb4_general_ci` 权重进行比较、唯一性检查和排序。标识符需要区分大小写时可显式声明 `COLLATE utf8mb4_bin`。已有表沿用元数据中保存的排序规则。中文列表可用 `ORDER BY CONVERT(fileName USING gbk), id`，其中 `id` 用来固定同权重文件名的分页顺序。MySQL 的 TINY、MEDIUM 和 LONG 文本及二进制大对象声明分别映射到 SimpleDB 的 TEXT 和 BLOB 存储类型。

`ENUM('refused','completed')` 读回成员文本，按声明顺序排序，严格模式拒绝未声明的成员。`DECIMAL(p,s)` 支持最多 38 位有效数字；通过 HTTP 传金额时可使用字符串或带类型的十进制参数保留精度。无符号整数支持各自的完整范围，`BIGINT UNSIGNED` 最大为 `18446744073709551615`。

`ON UPDATE CURRENT_TIMESTAMP(6)` 在其他列的值实际变化时刷新时间，显式赋给时间列的值优先。`UTC_TIMESTAMP(6)` 提供微秒精度。`ALTER TABLE ... ADD/MODIFY/CHANGE COLUMN ... FIRST/AFTER` 同时调整旧行的列位置。批量插入时，`last_insert_id` 返回首个自动生成的 ID。

#### MySQL 字符集、索引升级和建表语句

从 v1.9.2 起，可以在固定使用 `utf8mb4` 的 HTTP 连接上执行 `SET NAMES`。`SET NAMES utf8mb4` 和 `SET NAMES 'utf8mb4'` 均可用，不需要预先创建 SQL 会话。其他字符集会返回错误。下面的三个连接变量也可用 `SHOW VARIABLES` 查询。

```sql
SET NAMES 'utf8mb4';
SELECT @@character_set_client, @@character_set_connection, @@character_set_results;
CREATE TABLE settings (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  scope VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  `key` VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  label CHAR(12),
  body LONGTEXT,
  UNIQUE KEY scoped_key(scope, `key`),
  KEY old_label(label)
) AUTO_INCREMENT=123;
INSERT INTO settings(scope, `key`, label, body) VALUES ('app','abc','zh','中文🧩');
ALTER TABLE settings DROP INDEX old_label, ADD INDEX by_key(`key`, scope);
SHOW INDEX FROM settings;
SHOW CREATE TABLE settings;
```

- `ALTER TABLE` 可单独或组合执行 `DROP INDEX`、`ADD INDEX` 和 `ADD UNIQUE INDEX`。引擎持有表结构写锁，使用已有数据回填索引。组合语句中的任一操作失败时，整条语句回滚。大表需要预留回填时间和事务空间。
- `utf8mb4_bin` 的等值比较和唯一索引忽略尾部普通空格（U+0020），保留大小写差异。在上例的同一 scope 下，`'abc '` 能查到 `'abc'`，再次写入会报 1062，`'ABC'` 可以写入。`LIKE` 仍按原文匹配。需要逐字节比较时使用 `BINARY`。
- 新建或重新声明的列在 `SHOW CREATE TABLE` 中保留 `CHAR(n)`、`LONGTEXT` 等声明，内部仍复用 VARCHAR、TEXT 等存储类型。上例首次插入得到 123，随后主节点的建表语句包含 `AUTO_INCREMENT=124`。历史快照和重启后使用持久化号段上界的下一值，序号可能跳跃。CLI 逻辑备份仍单独恢复快照的自增水位。

**从 v1.9.1 及更早版本迁移**。先升级所有节点，再创建或修改使用新排序规则的表。旧表的二进制索引保留原有尾空格语义，导出时以 `utf8mb4_0900_bin` 表示，以免恢复时合并不同的旧键。要切换到新的 `utf8mb4_bin` 规则，非主键列可按原定义执行以下操作，保留实际长度、可空性、默认值等属性。

```sql
ALTER TABLE settings
  MODIFY COLUMN scope VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  MODIFY COLUMN `key` VARCHAR(64) COLLATE utf8mb4_bin NOT NULL;
```

如果原表存在仅尾空格不同的重复键，迁移会报 1062 并保留原表。按业务规则解决冲突后重试。主键列需按新定义建表并迁移数据。旧版本已丢失的类型别名和未生效的自增起始值无法自动推断，请根据原始 DDL 用 `MODIFY COLUMN` 补回类型，并按需用 `ALTER TABLE ... AUTO_INCREMENT = N` 调高序列。

### 5.2 半结构化 JSONB、倒排/数组通配索引与 JSON Schema 校验

```sql
CREATE TABLE events (
  id BIGINT PRIMARY KEY,
  payload JSON NOT NULL CHECK (
    JSON_SCHEMA_VALID(
      '{"type":"object","required":["city","score"],"properties":{"city":{"type":"string"},"score":{"type":"integer","minimum":0}}}',
      payload
    )
  )
);

-- JSON 倒排索引（统一索引标量路径与通配数组路径，并自动命中覆盖式 FastPlan 加速）
CREATE INDEX idx_ev_inv ON events (payload) USING INVERTED;

-- 等值点查与路径提取
SELECT id, payload->>'$.city'
FROM events
WHERE payload->>'$.city' = 'Shanghai'
LIMIT 10;

-- 多值数组通配路径范围/等值查询与 JSON_OVERLAPS
SELECT id FROM events
WHERE payload->'$.items[*].price' >= 100 AND payload->'$.items[*].price' <= 200;

SELECT id FROM events
WHERE JSON_OVERLAPS(payload->'$.tags', '["rust","oltp"]');

-- JSON Schema 详细错误报告
SELECT JSON_SCHEMA_VALIDATION_REPORT('{"type":"object","required":["id"]}', '{}');
```

### 5.3 在线非阻塞 `CREATE INDEX`

普通 `CREATE INDEX` 默认三阶段并发回填（`WriteOnly` 双写 → 分批 `Shared` 锁回填 → `Ready` 生效），不阻塞常规读写。若希望异步提交索引回填任务，请求时携带 HTTP 头 `X-DB-Async-DDL: true`，并通过 `GET /v1/admin/jobs/indexes` 查询回填进度。

### 5.4 复杂查询（CTE、窗口函数、子查询、集合运算、视图、触发器与 `EXPLAIN`）

```sql
-- 递归 CTE
WITH RECURSIVE seq(n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM seq WHERE n < 5
)
SELECT * FROM seq;

-- 窗口函数（支持 ROW_NUMBER / RANK / DENSE_RANK / NTILE / LAG / LEAD / FIRST_VALUE / LAST_VALUE / 滑动聚合帧）
SELECT id, dept_id, salary,
       RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS dept_rank,
       SUM(salary) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_sum
FROM employees;

-- 视图与触发器
CREATE OR REPLACE VIEW high_earners AS
  SELECT id, email, salary FROM employees WHERE salary >= 20000;

CREATE TRIGGER trg_audit_emp AFTER INSERT ON employees
FOR EACH ROW
  INSERT INTO audit_log (msg) VALUES (NEW.email);

-- 执行计划（表格格式与 JSON 格式）
EXPLAIN SELECT * FROM employees WHERE dept_id = 1;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1;
```

### 5.5 显式交互式事务与嵌套 `SAVEPOINT`

交互式事务支持 `RepeatableRead`（默认）、`StrictSnapshot` 等隔离级别，超大事务自动 Spill-to-Disk 溢写临时文件，并支持命名 `SAVEPOINT`：

```sql
-- 通过 /v1/tx/begin 获取 tx_id 后，携带 X-Tx-Id 执行：
INSERT INTO accounts (id, bal) VALUES (1, 1000);
SAVEPOINT sp1;
UPDATE accounts SET bal = bal - 200 WHERE id = 1;
ROLLBACK TO SAVEPOINT sp1;
RELEASE SAVEPOINT sp1;
-- 最后调用 /v1/tx/commit 提交
```

在交互式事务中执行普通表或索引 DDL 时，引擎先提交已有写入，再执行 DDL。即使 DDL 在执行时报错，先前的事务令牌也已结束。后续写入可重新开启事务。`/v1/tx/batch` 仍按接口约定原子执行整批语句。

跨 HTTP 请求持有命名锁时，先调用 `POST /v1/sessions`，再把返回的 UUID 放入每次 SQL 请求的 `X-DB-Session-ID` 请求头。`GET_LOCK('publish',0)` 取得锁返回 1，同租户的另一个会话已持有该锁时立即返回 0。重复获取需要对应次数的 `RELEASE_LOCK('publish')`。提交或回滚事务都保留锁，调用 `DELETE /v1/sessions/{id}` 可释放该会话的全部锁。会话空闲一小时后过期，主节点切换后需重新建立。会话默认启用严格模式，显式执行 `SET SESSION sql_mode=''` 后，非法枚举值写作错误成员（读回空字符串）。

#### MySQL 备份恢复、清表和监控

从 v1.9.1 起，恢复带表锁的 SQL 备份前，请将服务端和 `simpledb-cli` 一起升级到 v1.9.1 或更高版本。

`SELECT VERSION()` 与 `SHOW VARIABLES LIKE 'version'` 返回相同的版本字符串，包含 SimpleDB 产品名和构建版本。

`TRUNCATE [TABLE] logs` 清空单表，保留列、约束、索引和触发器，不触发逐行 DELETE 事件。空表也可以清空，下一次自动分配的 ID 从 1 开始。需要 DDL 权限。其他表通过外键引用该表时会拒绝清空。交互事务沿用上述 DDL 隐式提交规则，原子批次内的清表可随整批回滚。清理按页扫描并在一个事务中删除旧数据，大表应预留执行时间和事务空间。

已有 SQL 备份可用新版 CLI 原样导入空的目标库。示例文件 `backup.sql` 包含以下内容。

```sql
CREATE TABLE logs (id BIGINT PRIMARY KEY, msg TEXT, doc TEXT, payload BLOB);
LOCK TABLES `logs` WRITE;
INSERT INTO logs VALUES (1, _utf8mb4 X'E4B8AD', _utf8mb4 0x7B7D, X'00FF'),
                        (2, _utf8mb4 X'', NULL, NULL);
UNLOCK TABLES;
```

```sh
simpledb-cli load --url http://127.0.0.1:8000 --database default --format sql --input backup.sql
```

- `_utf8mb4` 以严格 UTF-8 解码，非法字节报错。还支持 `_utf8`、`_utf8mb3`、`_ascii`。`_binary` 和无前缀十六进制值保留原始字节。空串和 SQL NULL 分开处理。
- CLI 会在锁语句前提交当前批次，以同一 SQL 会话执行锁语句与后续批次，结束或出错时关闭会话。错误会中止导入，已提交的批次仍保留。建议在独立目标库恢复并核验后再切换业务。
- 自行通过 HTTP 恢复时，同一会话用独立的 `/v1/query` 请求执行 `LOCK TABLES` 和 `UNLOCK TABLES`，两者均放在交互事务和 `/v1/tx/batch` 之外。每次请求都带 `X-DB-Session-ID`，无论成功失败都要关闭会话。不要在收到错误后直接重试持锁写入，应先重新获取锁。
- 锁可一次指定当前库的多张表。READ 允许共享读、禁止写，WRITE 允许持有者读写并阻止其他会话读写。锁定需要 SELECT 权限，WRITE 还需要 INSERT 权限。锁定前等待已有写事务结束，之后冲突访问返回 1205。新的锁集合替换原集合。解锁、会话 SQL 执行失败、关闭或空闲过期会释放表锁。锁限当前主节点，新主节点和副本不继承锁，已有快照读取可继续。恢复期间将相关读写定向到同一主节点。

`SHOW TABLE STATUS [LIKE 'logs']` 分页扫描当前可见的键值对，包括事务自己的写入。大小为逻辑编码字节数，不含历史版本、WAL、压缩和文件开销。大库可使用 LIKE 缩小范围。单表行数超出 `max_scan_rows` 时以下四项均返回 SQL NULL，执行超时或存储异常会报错。

| 字段 | 计算口径 |
|---|---|
| `Rows` | 可见数据行数 |
| `Data_length` | 行及外置 BLOB 的键和值字节数，含主键 |
| `Index_length` | 二级索引和倒排索引的键和值字节数 |
| `Avg_row_length` | 数据大小除以行数，向下取整，空表为 0 |

总大小为 `Data_length + Index_length`，指标为 NULL 时总大小也应记为未知。

### 5.6 CBO 统计信息、高级 Join、子查询去关联与 MySQL 高频语法（v1.3）

```sql
-- 1. 收集表/列直方图、NDV 与 MCV 统计信息（同时后台在累计写入后自动触发采样）
ANALYZE TABLE employees;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1 AND salary > 20000;

-- 2. 关联子查询自动去关联（EXISTS / NOT EXISTS / IN / NOT IN / 标量聚合）
SELECT e.name,
       (SELECT COUNT(*) FROM orders o WHERE o.emp_id = e.id) AS order_cnt
FROM employees e
WHERE EXISTS (SELECT 1 FROM departments d WHERE d.id = e.dept_id AND d.active = 1);

-- 3. 多表 UPDATE ... JOIN / DELETE ... JOIN 与 DML RETURNING
UPDATE employees e JOIN bonus b ON e.id = b.emp_id SET e.salary = e.salary + b.delta WHERE b.approved = 1;
DELETE e FROM employees e JOIN terminated_ids t ON e.id = t.emp_id;
INSERT INTO employees (id, email, salary) VALUES (99, 'new@corp.io', 18000) RETURNING id, email;

-- 4. 在线 ALTER TABLE（含只升不降 AUTO_INCREMENT 水位设置）与 RENAME TABLE
ALTER TABLE employees MODIFY COLUMN email VARCHAR(255) NOT NULL;
ALTER TABLE employees CHANGE COLUMN salary base_salary BIGINT NOT NULL DEFAULT 0;
ALTER TABLE employees AUTO_INCREMENT = 1001;
ALTER TABLE employees RENAME INDEX idx_dept TO idx_dept_v2;
ALTER TABLE employees RENAME TO staff;

-- 5. INFORMATION_SCHEMA、SHOW 视图与 SQL Prepared Statement
SELECT TABLE_NAME, TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'default';
SHOW INDEX FROM staff;
SHOW TABLE STATUS LIKE 'st%';
DESCRIBE staff;

PREPARE find_staff FROM 'SELECT id, email FROM staff WHERE id = ?';
EXECUTE find_staff USING 99;
DEALLOCATE PREPARE find_staff;

-- 6. 语句级超时 Hint（也可使用 X-DB-Timeout-Ms 请求头或 timeout_ms 字段）
SELECT /*+ MAX_EXECUTION_TIME(2000) */ COUNT(*) FROM staff;
```

---

## 6. HTTP/JSON 协议与完整 API 参考

### 6.1 核心 HTTP 请求/响应头

| Header | 方向 | 说明 |
|---|---|---|
| `Authorization: Bearer <token>` | 请求 | 数据面传租户 API Key；`/v1/admin/*` 与 `/v1/router/*` 传 `--admin-token`。 |
| `X-DB-Tenant` | 请求 | 租户 Slug（默认 `default`；仅允许小写 ASCII 字母、数字、`_`、`-`，最长 64 字符）。 |
| `X-DB-Database` | 请求 | 目标数据库名（默认 `default`）。 |
| `X-Tx-Id` | 请求 | 交互式事务 ID（存在时强制路由至 Primary）。 |
| `Idempotency-Key` | 请求 | 写请求/事务提交幂等键；同键重放返回原结果，同键不同载荷返回 `409`。 |
| `X-DB-Min-LSN` | 请求 | 因果一致性水位（Read-Your-Writes）；Router 仅将读请求分流至已追平的 Replica，否则回退 Primary。 |
| `X-DB-As-Of-LSN` | 请求 | 历史时间旅行快照 LSN（支持历史 Schema 一致性读取）。 |
| `X-DB-Read-Preference` | 请求 | 读路由策略：`auto`（默认）、`primary`、`replica`（无健康副本返回 `503`）。 |
| `X-DB-Durability` | 请求 | 持久化级别：`sync`（默认，WAL 落盘后应答）或 `async`（内存确认并异步串行落盘）。 |
| `X-DB-Async-DDL` | 请求 | 设为 `true` 时，`CREATE INDEX` 立即返回并在后台异步回填。 |
| `X-DB-Timeout-Ms` | 请求 | 整个查询请求的超时（毫秒），也可通过请求体 `timeout_ms` 指定。可用 `/*+ MAX_EXECUTION_TIME(N) */` 缩短单条语句的限时。 |
| `traceparent` / `X-DB-Trace-Id` | 请求/响应 | W3C 分布式链路追踪透传与返回 Trace ID。 |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | 响应 | 当前响应对应的 LSN、实际执行节点角色（`primary`/`replica`）与耗时（ms）。 |
| `X-DB-Tenant-Suspended` | 响应 | 当租户处于暂停/迁移切流状态返回 `403` 时附带 `1`，供多 Cell Router 精准触发跨 Cell 拓扑同步与重定向（普通 RBAC/ReadOnly `403` 不附带此头）。 |

没有绑定参数的简单单表点查、更新和删除可以复用执行计划。例如，`SELECT n FROM slots WHERE id=1` 和 `SELECT n FROM slots WHERE id=22` 仅在末尾整数等值条件上不同。解析器确认该位置是点操作的查找值后，执行器每次单独绑定本次的值，仍按租户、数据库和表结构版本校验计划。事务批次中的每条语句也适用这一优化。显式参数与预处理语句沿用原调用方式。

带有简单整数比较条件的 `SELECT` 也可复用解析结果。例如，`WHERE n=4 AND id>=2 ORDER BY id LIMIT 1` 中的两个整数每次单独绑定，排序和条数限制保持原样。只有在解析树确认每个替换位置都是 `WHERE` 内列比较的右操作数时才复用。包含引号、注释或其他数值类型的条件交给原解析路径处理。

主键定位的单列更新还会检查是否能直接修改已解码的行内值。仅当表没有生成列或 JSON 列、所有二级索引都是不依赖目标列的普通 B 树、行结构完整且全部行内存储时，才复用未变的列并跳过索引键重算。新增索引或表结构变化后重新判断。行锁、冲突检查、类型转换、非空约束和事务回滚沿用原有规则。

非锁定的主键或二级索引有序扫描可以下推行数限制时，首批最多读取结果所需的键数，包含偏移量。过滤后行数不足时，在同一个快照上从上一次读取的位置继续扫描。所有分页共用扫描行数与内存配额。

优化器优先使用已有表统计中的总行数。只有缺少统计时，才会从内存表和 SST 估算总行数。当单侧范围超出采样直方图边界时，优化器会按至少一个样本的权重估计选择率，降低持续追加数据时误选大范围扫描的概率。

请求分流时，SELECT 和 WITH 语句在一次词法扫描中检查锁定读、LAST_INSERT_ID 和公共表表达式中的写操作。普通注释可以出现在锁定子句的关键词之间。引号内的内容和点号后的列名不会被当作锁定关键词。

点查发现可见版本后，会跳过最大时间戳不超过该版本的 L0 文件。删除标记也参与判断，历史快照仍可读到当时的值。

Primary 上的普通自动提交 `SELECT` 可以在最新的可读快照上完成，即使更晚的同步提交仍在落盘。`X-DB-LSN` 对应该查询实际读取的快照。携带 `X-DB-Min-LSN` 时，快照至少达到指定水位。`X-DB-As-Of-LSN` 仍指定确切快照。通过配置 `storage.readable_snapshots=false` 可恢复读取最新应用快照后等待持久化的路径。

Primary 在为事务分配提交 LSN 前检查 WAL 队列。默认最多允许 1,024 笔待写事务、全局约 64 MiB 和每租户约 32 MiB 的待处理写入。最老待写入超过 1 秒时暂停接纳新事务并返回可重试的 `503`。可以通过 `storage.wal_max_pending_transactions`、`wal_max_pending_bytes`、`wal_max_pending_tenant_bytes` 和 `wal_max_pending_age_ms` 调整，年龄设为 `0` 时跳过年龄检查。单笔大型事务可以占用整个相关字节预算并维持原子性。异步确认后预算仍保留到持久化结束。自适应合批从上一次同步批次发出时开始计时，空闲后的首笔写入可以立即发出。有前一批仍在落盘时，等待其完成的时间由 `group_commit_interval_ms` 限制，最多 5 ms。`storage.adaptive_group_commit=false` 恢复固定的同步合批等待。

分布式 Cell 在预写、提交、回滚、解锁或装载数据前，如果最老 WAL 请求已等候达到年龄上限的一半，会先在表结构锁和本次 RPC 的行锁之外等待队列推进。等待预算为年龄上限和 1 秒中的较小值。此时不占用新的 WAL 名额，不重新执行 SQL。等待结束后仍检查主节点身份和全部准入阈值。持续过载时仍可能返回 503。关闭年龄限制也会关闭这段等待。分布式读取可能需要确认事务状态并清理遗留锁。如果这一步暂时繁忙，Router 会在现有读重试预算内使用原快照再读，最多因此额外尝试两次。持续繁忙仍会返回 503。

指标 `simpledb_wal_admission_rejected_oldest_age_total` 统计笔数、全局字节和租户字节均有余量，但因最老待写事务达到时限而被拒绝的请求。它是 `simpledb_wal_admission_rejected_total` 的子集。在待写事务数量很少时，连续多个慢同步批次也可能让最老事务的累计等待超过时限。可同时观察 `simpledb_wal_oldest_pending_us`、`simpledb_wal_pending_transactions` 和 `simpledb_durable_lsn` 来定位这种停顿。

### 私有本地卷上的追加 WAL 原型

停写后把完整数据卷复制到独立的本地卷，仅挂载给一个 Primary。在节点 JSON 中设置 `{"storage":{"local_append_wal":true}}`，用 `simpledb primary --config node.json --storage file:///data` 启动。首次打开会转换该副本的 WAL 目录。原型要求对象存储协调模式和独占卷，不可在同一卷并行运行旧二进制、Replica 或 HA 节点。

每个同步批次追加一帧，包含原有 WAL 段、序号、任期、校验和及完成标记。活动日志的数据同步成功后，提交器才确认该批次。活动日志达到 2,048 帧或 8 MiB 时，下一次追加先把原文件封存，完成封存目录同步，再原子替换活动文件并同步卷目录。单个大事务可以完整跨过软上限。Linux 使用数据同步方式打开活动文件，通过向量写一次提交帧头、负载和完成标记；只有完整帧写入成功后才应答。其余平台对完整帧显式执行数据同步。正常写入时无需为每帧创建旧格式文件。回收整个封存文件时可直接删除，部分回收和离线导出会先转换为旧格式段。

在私有本地追加模式下，自适应提交器在上一批同步期间接收的事务会赶上下一批。等待结束后先取出就绪事务。小批可以等到配置的收集期限，已有 8 笔就绪时立即发出，避免继续等待定时器。

重启校验封存文件和活动日志，重新建立每帧的位置索引。只有活动日志末尾未完成的帧可截除。完整帧损坏、封存文件截断或与另一份有效历史内容冲突会使恢复失败。启动扫描时间和内存索引大小随保留历史增长。带 etcd 任期索引的本地卷不适用于此模式。

停止 Primary 后可直接执行离线 PITR。切回旧写入路径或 v1.8.0 前，在同一私有挂载上用新二进制执行 `simpledb wal-export --storage file:///data`。命令成功退出后才把卷交给旧版。转换可在中断后重试。


`/v1/metrics` 导出可读 LSN、WAL 待处理笔数和字节、最老待写入年龄，以及合批排队、编码、持久化和可见性等待累计时间。累计时间字段以 `_us_total` 结尾，单位为微秒。

### 三副本 WAL 原型

`storage.replicated_wal` 默认为 `false`。默认模式在共享对象写入和索引提交完成后才确认同步事务。实验模式可复用 etcd 的 Raft 日志，或单独部署[独立日志副本](#独立日志副本)。以下先介绍复用 etcd 的方式。三台数据库仍为一主两备，三个 etcd 投票成员各自需要可靠的持久卷。启用前应升级所有读写节点、PITR 和引导工具，配置 etcd full，把下列配置应用到所有数据库节点。主库启动和升主时会检查三个成员均为投票成员。实验期间不要改变成员配置。

```json
{
  "storage": {
    "replicated_wal": true,
    "local_append_wal": false,
    "wal_upload_concurrency": 1,
    "group_commit_interval_ms": 2
  }
}
```

小批次在同一笔 etcd 事务中校验写入代次、保存 WAL 内容、提交索引并更新头指针。事务成功后按序发布持久化位置并唤醒同步写入者。超过 64 KiB 的批次、隔离标记和归档落后至少 2,048 个序号时的新批次使用同步共享对象路径。这个上限约束当前待归档的有效载荷，etcd 的历史版本、索引和存储碎片还会占用额外空间。需要监控 etcd 的存储配额、压缩、磁盘同步延迟和可用多数派。

三副本模式为当前主库单独启动一个 WAL 线程，负责首次连接首选日志成员、收批、顺序提交和确认。普通 SQL、后台归档和租约保活仍由原运行时处理。新主会在写入前重新检查投票成员。线程创建失败或成员检查失败会阻止主库打开。

在已配置的 etcd 端点中，主库会尝试选出一个自报为当前集群 Raft 主成员的端点，优先向它提交小批次。探测最多等待 400 ms，直连 RPC 超时设为 500 ms。探测不成功或直连报错时使用原端点池。此后由归档任务间隔至少 2 秒尝试恢复直连，前台提交不用等待探测。重试仍检查写入代次、序号及内容摘要，响应丢失不会重复提交。切换期间，端点池在原请求期限内可以重发两次相同的条件事务，每次等待 300 ms 后才尝试下一次。若提议迟迟未返回，从发起后约 40、150、350 ms 起尝试用独立的线性一致读查验代次和原索引。只有写入代次、序号、最大时间戳与内容摘要都匹配，且本地主租约仍有效时，才能按确认顺序回复。读不到记录或读请求失败时仍需等待原提议或安全重试。

自适应收批以 32 笔为目标。若前一批仍在提交，先等它完成，最多等十个收批间隔且不超过 20 ms。这段时间与前批的持久化重叠。如果前批提前完成，立即重新检查队列。当上个同步批次的笔数与当前可用请求数合计达到 24 时，允许再等一个收批间隔，上限 2 ms。等待前一批完成后已有至少两笔请求且批次未满时，比较额外等待期间与此前从上次派发起的请求到达速率。新增笔数受剩余目标数和前一批笔数限制，等待时间按实测值计。速率比按 2 倍封顶，指数移动平均每次赋予新样本 25% 权重。平均比值低于 0.75 时跳过七次符合条件的额外等待，达到 0.75 但低于 1 时跳过三次，随后重新采样。合计不足 24 笔时，如果等待前一批完成时已攒到至少两笔，或上批不超过一笔且收批间隔已过，就直接处理现有队列。否则额外等待上限为 400 微秒。定时器精度和调度可能拉长实际等待。批次字节数、租户限制和确认顺序保持不变。

归档任务在低负载下间隔 150 ms。一次归档达到 12 批时，下一次通常等待 750 ms 以减少小文件。若已知仍有积压，或刚完成的非空归档已耗时至少 750 ms，立即复查，以便发现上传过程中新增的批次。每个 `.wpack` 对象最多容纳 240 个同代连续批次、总计不超过 4 MiB。上传成功后，每次用一笔带代次和版本条件的事务切换最多 60 批索引并移除对应的待归档内容。任务中断时，后续页面仍可从多数派日志取回。归档间隔不保证恢复时间或最大积压时长。归档未完成时，接管、追赶和带协调器的 PITR 可以直接读取已提交的 etcd 内容。仅从对象存储恢复时，只能依赖已有检查点和连续的已归档记录。如果所有日志卷同时丢失，最新确认的事务可能丢失。旧版工具无法解析归档包。

在 etcd full 模式下，备库分别监听 WAL 和 Manifest 的最新位置，避免接收批量归档和回收产生的历史索引变更。断线后会重新同步。启用三副本日志后，若 WAL 推送持续推进，轮询间隔不超过 50 ms 时可合并本周期的监听通知。更长的轮询间隔下，一次推进只合并一次通知。轮询发现仅 WAL 落后且推送刚有进展时，等待推送追至已读的序号，4 ms 超时后回源检查。定时轮询仍按原有间隔核对最新位置。在优先使用推送的配置下，后台轮询在应用锁外一次读取两个进度值，若本地进度已追平则跳过重复拉取。显式同步请求仍执行完整检查。若清单仅更新文件布局或快照固定信息而刷盘位置未变，备库沿用现有内存表。启用三副本日志时，备库将较大内存表的裁剪及旧表释放交给阻塞线程。切换期间仍串行应用 WAL，已刷盘位置之后的版本和删除标记保留。

该模式下，每张内存表另有一个按键过滤器，最多占 128 KiB。它仅跳过确定不存在的键，匹配时仍按原有的多版本规则查找。

主库将冻结内存表的构建和释放、合并文件的收尾工作交给阻塞线程池。缓存命中的合并也会定期让出执行时间。刷盘和合并成功上传 SST 后，会将文件中的压缩块放入现有的一级缓存。首次命中时再校验和解压，未命中仍从持久存储读取。压缩块和解压后的块共用 `storage.block_cache_bytes` 预算。对 16 至 4,096 条且估算大小不超过 512 KiB 的解压块，首次缓存点查时会按需建立块内定位表，预算中每条记录为槽位预留不超过 4 字节。定位后仍校验完整键和快照时间。哈希冲突、较旧快照等情况沿用有序查找。定位表不写入 SST。合并结果发布成功后，主库会按输入文件的块索引清理旧的一级缓存，仍在读取旧版本的查询可按需回读原文件。此缓存不参与提交确认或恢复判断。

启动、升主和备库追赶时，同一归档包中最多 60 个连续日志帧合并为一次范围读取。每帧仍单独校验内容摘要及 WAL 序号。

回收仍受检查点和宽限期约束。每次删除不超过 1,024 个 etcd 日志索引键，每次都检查写入代次。后台按每组最多 8 个对象、组间启动间隔至少 500 ms 的节奏删除已回收的归档。手动回收不受此限速影响。

在 `RUST_LOG=simpledb_wal_timing=debug` 下，`wal_raft_leader` 记录优先端点的成员 ID，`wal_replicated_txn` 记录多数派提交尝试（`direct` 表示收到优先端点响应，`reconciled=true` 表示由线性一致读确认），`wal_archived` 记录归档范围、扫描时剩余条数、读取和组包（`read_us`）、对象上传（`put_us`）、索引发布（`publish_us`）的耗时。`wal_receivers_gone` 表示持久化完成时已有等待者离开，`dropped` 是无法投递通知的数量。需结合客户端记录判断实际确认数。使用 etcd 键前缀 `<prefix>/<cell_id>/replicated/pending/` 可核对待归档条数。未配置 `wal_voters` 时，如需切回默认模式，先停写，等该前缀为空，停止旧主并在所有节点关闭开关。新版主库会在取得新代次后补归档遗留数据，失败则拒绝带未归档尾部进入默认模式。保留支持 `.wpack` 的二进制文件。

#### 独立日志副本

要把每批写入的 etcd 提交移出前台，给同一 cell 增加三个专用的 `wal-voter` 进程，在所有数据库节点配置 `storage.wal_voters`。本原型要求启用 HA 租约和 etcd full，保留三个 etcd 投票成员。etcd 负责选主、分配写入代次及保存索引。每组数据库、etcd 和日志副本应位于一个故障域内，三组分开部署。

在三个日志节点分别运行下例命令，每个进程独占支持文件锁、同步写和原子重命名的持久目录。服务端证书的 SAN 应包含该节点的实际地址。使用私有网络和双向 TLS，客户端 CA 只为此 cell 的可信数据库签发证书。下方 JSON 是数据库配置片段，需合并到已有的 HA 和对象存储配置中。

```sh
simpledb wal-voter --listen 0.0.0.0:7273 --directory /data/wal-voter \
  --tls-cert /pki/server.crt --tls-key /pki/server.key --tls-client-ca /pki/client-ca.crt
```

```json
{
  "storage": {
    "replicated_wal": true,
    "local_append_wal": false,
    "wal_upload_concurrency": 1,
    "wal_voters": {
      "endpoints": ["w1:7273", "w2:7273", "w3:7273"],
      "tls": {
        "ca_cert_path": "/pki/server-ca.crt",
        "client_cert_path": "/pki/db.crt",
        "client_key_path": "/pki/db.key"
      }
    }
  }
}
```

首次启用时停止旧版写入者，先启动三个日志进程，再启动数据库。首次打开要验证三份不同的卷身份，此后按端点顺序固定。禁止颠倒端点、复制日志卷、用空目录替换旧卷或将旧快照接回投票。该原型不提供在线成员替换。再次升主时，至少两份原卷要能持久记录新代次，并返回旧代次中尚未索引的连续日志。新主补齐索引后才能写入。多次接管中断也要保留这些卷。

小批次并行发往三个日志副本。每个副本确认前先同步落盘。主库按序确认至少两份副本都已持久化的连续前缀，并检查租约有效性。日志队列最多保留 256 个未索引批次，满时等待索引发布。超过 64 KiB 的批次、控制记录及达到归档积压保护线的写入仍走同步对象路径。超时或断线的请求可能在恢复后可见。用事务标识核对结果或使用幂等写入，不要把超时当作回滚。

启用自适应收批后，专用日志副本模式在存在未确认批次时继续收集新写入。最近发出的批次达到持久水位就结束这一轮等待，无在途批次时直接发送已就绪的写入。仅有一批在途、上批和本批均为单笔且队列为空时，从上次发送起最多等一个间隔，上限 2 ms。其余收批预算为十个间隔，上限 20 ms，新增请求不会重置截止时间。满 256 笔、达到字节或租户限制、遇到控制操作时可提前结束。等待到期只允许发出下一批，事务仍须通过原有持久化检查才能同步确认。

独立日志端口使用双向 TLS。双方协商到 `simpledb-wal/2` 后，主库在每个连接上最多保留 4 个未确认的追加请求，合计最多 256 条 WAL，每条不超过 64 KiB。投票者收到第一组后立即落盘，后续已到达的连续帧可共用一次同步，成功后只返回该组最后一个持久序号。选主承诺单独落盘。断线后主库重新核对代次和卷身份，只从已确认或已建索引的位置之后补发。升级已有独立日志集群时，建议先逐台升级投票者。任一端只支持原协议时仍使用一问一答。日志文件格式和客户端 HTTP 接口保持不变。

在 Linux 上，日志投票者成功预留磁盘空间后，首次写过已初始化区域时会把本次记录补零到 256 KiB 边界，范围不超过已预留空间。后续追加覆盖零尾，文件大小可能大于逻辑记录末尾。每次追加仍要同步落盘。重启时校验记录、裁去允许的断尾或全零后缀；完整记录校验失败会拒绝打开。预留失败或平台不支持时沿用逐次追加。

主库 `/v1/metrics` 的 `simpledb_wal_voter_collect_total` 和 `simpledb_wal_voter_collect_us_total` 统计在前批未完成时收批的次数和累计微秒数。该时间会和上一批的持久化重叠。用同一时段 `simpledb_group_commit_txns_total` 及 `simpledb_group_commit_batches_total` 的增量求每批事务数。投票者可能合并多个帧，物理同步次数应在投票进程上另行测量。

后台发布器在持久序号前进 120 批或约 250 ms 的 PITR 屏障到期时处理已确认的连续前缀。归档包上传成功后直接向 etcd 分页发布最终索引。上传失败、60 ms 内未获成功响应或超出本包容量的部分走原有待归档路径。强制排空、日志队列已满和接管恢复仍可直接将日志及索引写入 etcd，不必等待这次上传。

有新索引时，最后一页成功发布的 etcd 事务可以同时更新 PITR 屏障。没有新记录、并发排空或通过回读确认最后一页时，仍单独以写入代次为条件发布屏障。归档游标已越过同一代次的已索引水位时可跳过空扫描。新写入与游标相差达到 2,048 个序号时，仍触发同步对象写入保护。

评估积压时要同时比较 `meta/wal/head` 的 `max_ts` 和主库持久 LSN，并检查 `replicated/pending/`。接入 etcd 的 PITR 会等待主库发布覆盖恢复请求时点的索引或完成接管，等待超时会报错。只用对象存储恢复可能缺少新近确认的写入，尤其是同时丢失所有日志卷时。

多条索引可共享同一个 etcd 修订号。归档只有在当前头指针仍精确指向该页末尾的待归档记录时才会替换它。若旧版本曾把头指针退到归档分页边界，新主会检查同一创建修订号内的连续索引和写入代次，在取得多数派承诺后恢复正确位置。遇到缺口、跨创建修订号或身份不一致时停止接管。不要手动删除日志索引或改写头指针。

切回默认模式时停写，停止原有数据库进程，保留三个日志进程和 `wal_voters` 配置，把 `replicated_wal` 改为 `false`。先启动一个支持本格式的新主，确认恢复成功、`replicated/active` 已消失且 `replicated/pending/` 为空，再移除 `wal_voters` 并停用日志进程。存在活动记录时，未配置该组副本的新版主库会拒绝接管。旧二进制无法执行此检查，禁止直接降级。

#### 多 Cell 共享日志（可选）

同一故障域内的多个 Cell 可以共用一个投票进程和持久目录。仅将属于同一信任域、可共用客户端 CA 的 Cell 放在一起。在三个独立故障域各启动一个进程，每个 Cell 固定使用一个端口。

```sh
simpledb wal-voter --shared-wal \
  --listen 0.0.0.0:7271,0.0.0.0:7272,0.0.0.0:7273 \
  --directory /data/wal-shared \
  --tls-cert /pki/server.crt --tls-key /pki/server.key --tls-client-ca /pki/client-ca.crt
```

Cell 1 配置三个端点 `w1:7271`、`w2:7271`、`w3:7271`，其他 Cell 分别使用 7272 和 7273。每条流保留自己的卷身份、写主代次、日志序号和连续持久前缀。同一共享进程会拒绝让两个端口给同一个 Cell 投票。一个进程或设备失效会同时影响所承载的每个 Cell 的一票。仍需为每个 Cell 配置跨三个故障域的投票者。

写入线程合并已到达的不同流，空闲时不等其他流。一次同步成功后分别通知各流，主库按原规则独立等候两票。共享写入或同步失败时，整组不返回成功，投票进程退出。设置 `RUST_LOG=simpledb_storage::wal_voter=info` 后，每秒输出累计 `syncs`、`streams` 和 `merged`。分别统计成功持久化的批次数、这些批次覆盖的流数之和、涉及多条流的批次数，包含 Prepare 和轮换。按同一时段增量计算合并比例。

共享格式 `SMDBVOT3` 要求独立的新目录，持久保存 1 至 32 个不同的非零端口。重启时可调整监听顺序，必须保留原端口集合和 Cell 对应关系。旧单流目录与共享目录不能互开。更换格式前，按前节切回默认模式的步骤对每个 Cell 停写、恢复并排空，确认已退出原投票组，再以全新三卷启动新组。不要删除活动卷或直接更换投票者，回切时同样执行退出和重新加入流程。

#### 2.0 分区表的请求与恢复约定

开启 Router 的 `--distributed` 后，所有 Router 必须指向同一默认 Cell，使用一致的 Cell 路由、目录和时钟配置。未配置 etcd 时，默认 Cell 通过同步 WAL 持久化目录、分布式表 ID 和时钟窗口。使用 etcd 时，目录订阅、内嵌 TSO 选主、请求租约、活跃快照与 GC 下界由 etcd 管理。租约返回的目录版本用于校验缓存，订阅中断后会重新同步。已运行的 Router 可以在默认 Cell 停机时继续访问其他正常分区，前提是请求不需要该 Cell 提供认证、幂等决议或数据。启动绑定校验、跨 Cell DDL 和 GC 仍可能等待默认 Cell。未配置 etcd 时，默认 Cell 还负责快照与 DDL 协调。

| 场景 | 客户端行为 |
|---|---|
| 读取分区表 | 用 `POST /v1/query`。响应头 `X-DB-Global-Ts` 是全局时间戳，后续读取可用 `X-DB-Min-Global-Ts` 指定下限。用十进制整数或字符串保存完整精度。无法满足下限时返回 503，快照已回收时返回 409。 |
| 普通表和 DDL | 普通表继续使用 Cell LSN。分布式 DDL 的版本见 `X-DB-Catalog-Version`。为兼容旧协议，分布式响应保留原数值字段。收到全局时间戳或目录版本时，请勿将该数值写入普通表的 `X-DB-Min-LSN`。 |
| 交互事务 | `gtx:` 会话由发起 Router 托管。事务内不能混用普通表和分区表。相关表被拆分或新建全局索引后，旧事务返回 409，需从开始处重试。未提交会话随 Router 退出而丢失。 |
| 写请求重试 | 对自动提交 DML、`/v1/tx/batch` 和 `/v1/tx/commit` 设置 `Idempotency-Key`。同一租户和主体重试时，保持路径、数据库、事务 ID 和请求体字节一致。重放返回原提交时间和影响行数，并带 `X-Idempotency-Replayed: true`。同键不同请求返回 409。决议未明时保留原键重试。分布式幂等记录目前没有自动过期机制。 |
| 尚未支持的入口 | 分区表暂不支持 `/v1/query/batch`、`/v1/query/stream`、预编译执行、`UNION ALL` 和单 Cell 逻辑导出。相关请求返回 400。导出范围内包含可见分区表时，创建导出会话即失败。 |

**提交与恢复**　Async Commit 仍对符合条件的同表事务生效。正常路径完成预写并推进全局时间后即可返回。协调者和锁恢复流程都先在主锁所在 Cell 确认持久决议，再处理其他 Cell。主锁结果未知时保留次锁等待后续恢复。客户端收到 503 时不要推断已回滚。

Router 重启后，跨 Cell 批次在所需路由登记齐全前返回可重试的 503。恢复期间，GC 会保留未决事务需要的主锁决议。读请求在同一快照上逐笔处理已提交事务遗留的次锁。长时间争用仍可能返回 408。

**热点批量写入**　对于按主键更新多个 Cell 的批次，Router 对带幂等键的请求先查持久化决议。命中时校验请求内容并返回原结果。未命中或遇到在途决议时，由批次中按固定顺序选出的一行所在的 Cell 排队。轮到该请求后，Router 用新快照再次核实决议再写入。带键写将决议和数据放在同一事务内。跨 Cell 时，满足条件的带键批次也可使用 Async Commit。关闭异步提交或启用严格灾备时使用经典 2PC。符合 Async Commit 条件的无键批次仅在检测到争用后排队。排队只影响执行顺序，节点重启、等待超限或占用到期时仍由 MVCC 和原提交协议处理冲突。批次只在一处排队，其他行上的冲突仍可能返回 409。

**幂等记录放置**　新建目录用主体与幂等键的哈希选择 4,096 个桶之一。桶首次分配时优先选择首个写入目标 Cell，归属持久保存。换 Router、拆分或同键换请求体都不会改变归属。桶与数据分处不同 Cell 时仍需 2PC。归属 Cell 下线时需先恢复该 Cell，不能直接改派。旧目录保留默认 Cell 的既有决议位置，避免升级后重复执行。

**访问登记与去 etcd 热路径（Schema Lease + Dekker 独占屏障）**　普通表独立语句核对本地 Schema Lease（或目录版本）后直接转发。启用 etcd 分布式模式时，每个 Router 通过统一前缀 Watch 实时增量同步目录与路由表，并维护本地 `SchemaLeaseTracker`（默认租约 15 秒，心跳周期 3 秒，同时通过 `nodes/{node_id}` 上报 `loaded_schema_version`、`min_active_tx_ts` 与 `acked_barrier_rev`）。常规读写在租约有效、已注册节点租约且无全局独占/目标表 F1 DDL 冲突时直接命中零 etcd RTT 的 `lease_fast` 路径；任意独占操作（如跨表 DDL、Rebalance、PITR 备份/恢复）在 etcd 写入 `access/request/w/` 后，通过 Dekker 内存序屏障等待全部存活 Router 排空在途 `lease_fast` 请求并确认 `acked_barrier_rev` 后再放行，确保并发独占操作与无锁热路径之间严格线性互斥。对于单表建表（`CREATE TABLE ... PARTITION BY`）与无全局索引的单表删表（`DROP TABLE`），启用 etcd 时优先走 Google F1 表级在线 DDL 路径（仅锁定目标表与目标落点 Cell，不阻塞无关表的 `lease_fast` 读写与不健康无关 Cell）。

为避免同一 Router 上高并发单行自动提交点写（无幂等键、无全局索引、单目标分片）集中产生 Percolator 锁风暴，Router 在分配事务时间戳前按 `(tenant_id, table_id, pk)` 维度本地排队（`HotKeyGuard`），同时 1PC 自动提交重试具备有界抖动退避与超时预算（最多 64 次 / 5 秒）；跨 Router 并发仍由 MVCC 与 Percolator 锁协议保证。

**内部 HTTP/2 gRPC 复用与 Multi-LS DataNode**　Router 与 Cell / DataNode 之间复用单端口 HTTP/2 gRPC（`DistDataService::{Unary, ScanStream, LoadStream}`、`TsoService::StreamTso`、`ReplicationService::SubscribeWal`），通过 `x-db-ls-id` 元数据头路由 Multi-LS DataNode 内的目标 LogStream（多 LS 节点缺失该头时 fail-closed 拒绝，防止静默路由到默认 LS），并通过 `x-db-wire-ver` 校验内部协议大版本；不可用时自动降级回 HTTP `/internal/dist/rpc`。`simpledb datanode` 支持单进程承载多 LogStream（`--shards`），对 `file://` 与 `s3://`/`gs://`/`azblob://`/`oss://`/`r2://` 统一按 `<ls_id>` 自动隔离存储子前缀并禁止同存储根重复挂载多个 Primary；支持共享全局内存预算（`--memory-limit-bytes`，联动 MemTable 写背压/早冻结与 SQL QoS）、共享 NVMe Slab L2 缓存（`--cache-dir` / `--l2-cache-bytes`）、独立前台/后台 Tokio 运行时（`--worker-threads` / `--bg-threads`）及单端口 Multi-LS WAL Voter 客户端协议（`--wal-voters` / `--replicated-wal`）。Router 支持通过 `--auto-split-bytes` 开启后台零拷贝自动分裂巡检，持久化存储默认使用对象存储持久 SST 引用钉（`sst_refs/{sst}/{holder}.pin`），支持跨进程与重启安全的共享 SST 引用计数 GC。

Router 的 `/v1/metrics` 暴露分布式可观测指标：`simpledb_dist_schema_lease_valid`、`simpledb_dist_schema_lease_version`、`simpledb_dist_schema_lease_fast_path_total`、`simpledb_dist_schema_watch_events_total`、`simpledb_dist_grpc_unary_total`、`simpledb_dist_grpc_scan_stream_total`、`simpledb_dist_grpc_load_stream_total`、`simpledb_dist_grpc_http_fallback_total`、`simpledb_dist_auth_cache_{hits,misses,invalidations}_total`，以及事务与调度指标 `simpledb_dist_tx_{1pc,2pc_async,2pc_classic,retries}_total`、`simpledb_dist_locks_resolved_total`、`simpledb_dist_partial_agg_total`、`simpledb_dist_splits_total`。

**升级注意事项**　Router 与 Cell 的内部 RPC 格式已变化，请配套升级。先升级所有 Cell，再统一切换 Router。使用大目录恢复前确认所有 Router 均已更新。旧版本遗留的分区表如果没有目录绑定，启动会拒绝自动接管。请先核对所有 Cell 的表名、表 ID 和分区映射，排查同一 ID 对应多张表的情况，完成数据迁移后再启用新目录。新代码不会自动拆分历史上已混写的数据。

**事务作用域与 SQL**　`POST /v1/tx/begin` 可用 `X-DB-Distributed-Tx: true` 固定分布式事务，用 `false` 固定本地事务。省略时，如果租户有分区表，首条查询或写入确定作用域。分布式 `repeatable_read` 和 `strict_snapshot` 使用 BEGIN 的全局时间，`read_committed` 逐语句刷新，均叠加事务自己的写集。自动绑定普通表时，本地快照从首次访问普通表开始。分布式写集最多 20 万个逻辑键，键和值总计不超过 64 MiB。幂等记录与数据同 Cell 时一次同步 WAL 提交，跨 Cell 继续用 2PC。

`EXPLAIN DISTRIBUTED` 可查看本地和全局 B-tree 等值查找。全局索引按原快照回表并复核谓词。旧快照、事务覆盖和不完整索引条件可回退到扫描。投影、过滤、部分聚合和局部 Top-K 在 Cell 侧执行，Router 负责全局归并与 OFFSET。分区表拒绝带 ORDER BY 或 LIMIT 的 UPDATE、DELETE，拒绝 REPLACE、ON DUPLICATE KEY UPDATE 和含分区表的 DROP DATABASE / SCHEMA。普通表与分区表的 JOIN 仅支持当前读，两侧使用各自的读取时间，禁止指定全局历史时间。字符型主键和路由按列排序规则生成比较键。升级前先按新规则查重，重建旧的非二进制排序主键和相关分区、索引。

**分区表 JOIN**　两张表按连接键共置且计划允许时，Cell 本地执行连接。其他等值连接可使用广播、批量主键查找或 Router 哈希连接。Cell 只返回所需列，并可提前执行限定到单表的简单比较。LEFT JOIN 的右表过滤条件保留到补齐 NULL 之后。有事务写集覆盖的 Cell 先在 Router 合并写集，再过滤和投影。

多表查询中，未融合聚合的共置连接、广播连接和带运行时过滤的扫描可能产生大量中间行。对共置内连接，Cell 根据过滤后的实际构建行数和两侧扫描规模估算输出。预计超过剩余查询内存时，可以在扫描探测侧前要求分页。实际构建和输出按行申请共享配额，超过查询内存或中间行数上限时也会要求分页。只要一个 Cell 发出该信号，Router 就丢弃本次下推的整批结果，按原快照分页读取所需输入并分桶连接，必要时写入临时文件。查询沿用原截止时间和内存配额。超时、租户或节点内存不足等错误仍会返回给调用方。

对按单个有符号整数列关联的标量聚合，若外层连接结果可驻留内存且键集较小，Router 可把去重后的键下推到各 Cell，合并各分片的部分聚合后再关联。这样可以保留重复的外层行，缺失分组返回 NULL。AVG 使用全局总和与非空计数计算。

在同一语句快照内，若唯一键连接已保留完整的明细分组，Router 可以直接用小批次计算关联聚合，也可以把 HAVING 已计算的精确 SUM 带入后续连接。对复合主键关联，只有外层比较能排除缺失分组时，才允许先用唯一键集合筛选分组输入，再查找匹配的主键。满足条件的多表内连接可以先传递筛选键并缩窄中间结果，或在共置 Cell 上直接连接和聚合。有事务写集时跳过这些改写。

对同一明细表上的一对 EXISTS 和 NOT EXISTS，若关联键是主键首列且独立决定分区，Cell 可按键顺序一次读取整组。它先检查组内其他成员，再过滤目标成员，并按匹配的明细行数保留重复行。此路径要求关联键和成员键都是非空有符号整数，外层与反连接的明细条件相同。滚动升级时先升级所有 Cell，再启用能发送 `PeerGroups` 任务的 Router。

长顺序扫描可以将同一 SST 内相邻的冷块合并为一次范围读取，预取窗口最多 8 块，每次合并最多 512 KiB。缓存命中、可跳过的块和扫描上界会截断合并。消费各块时仍独立校验 CRC 和解压。点查和反向扫描沿用单块读取。大批量 MVCC 点查可在一次锁检查和同一快照下并发查找最多 8 条写记录，结果按输入键顺序返回。

独立的双表 `RouterHashShuffleJoin` 在内存中为右表建立哈希表，逐页匹配左表。右表投影后估算超过 8 MiB 时，Router 改用本地临时文件，按连接键将两侧分成 16 个桶，逐桶连接。请为 Router 临时目录预留空间。每条查询的临时文件合计上限为 1 GiB，右表单桶估算上限为 64 MiB。键分布过于集中时，即使其他桶为空，查询也可能超限。连接结果和 DISTINCT 状态仍受内存限制。

#### 分区运维与全局时间点恢复

下面三个 POST 接口使用 Router 管理凭证。使用独立的空目标集群演练恢复，并在集群之外保存归档。恢复会保留原租户名，需要目标已配置该租户和归档涉及的 Cell ID。

| 路径 | 请求与结果 |
|---|---|
| `/v1/router/distributed/rebalance` | `{"tenant":"default","dry_run":true}` 预览每表候选。设为 `false` 时，每轮最多移动一个分区。 |
| `/v1/router/distributed/backup` | `{"tenant":"default"}` 导出该租户所有数据库的分区表、全局索引和保留的已提交版本。响应为含 SHA-256 校验的二进制归档，响应头 `X-DB-PITR-From` 与 `X-DB-PITR-Through` 给出可恢复的闭区间。 |
| `/v1/router/distributed/restore` | 上传归档原始字节。用 `X-DB-As-Of-LSN` 指定区间内的十进制全局时间戳，省略时恢复至区间末端。目标租户必须没有分区表，普通表同名也会拒绝。恢复会重新分配表 ID、重建本地索引，再一次发布目录。 |

```sh
curl -fsS -D snapshot.headers -o snapshot.sdb -H "Authorization: Bearer $ROUTER_ADMIN" -H 'Content-Type: application/json' -d '{"tenant":"default"}' "$ROUTER/v1/router/distributed/backup"
curl -fsS -X POST -H "Authorization: Bearer $TARGET_ADMIN" -H 'Content-Type: application/octet-stream' -H "X-DB-As-Of-LSN: $GLOBAL_TS" --upload-file snapshot.sdb "$TARGET_ROUTER/v1/router/distributed/restore"
```

- 在所有 Router 上统一配置 `--pitr-retention-secs`。默认 0 沿用原 GC 周期，不保证保留历史时长。时间窗口从最后一次目录变更和 GC 下界中较晚的位置开始，旧目录缺少时间记录时仅支持归档末端。普通表、账号、幂等决议、拓扑和未提交事务不随归档迁移。恢复后使用新集群返回的时间戳。
- 备份在独占目录租约下确定快照上界，这一准备阶段超时为 90 秒。随后 Router 在共享租约下按页收集历史，允许并发读写。若切换租约时目录版本发生变化或快照已被回收，请重新备份。恢复先校验完整归档和目标时间戳，再持独占租约分批装载，最后一次性发布所有表。使用 etcd 时，大目录会按批暂存元数据，切换目录版本后所有表才对外可见。
- 归档沿用 `SDB2PIT1` 格式与 SHA-256 校验，兼容旧归档。新版 Router 可处理超过 64 MiB、超过 100 张表的归档，单条记录与单次内部 RPC 仍须满足 64 MiB 限制。备份和恢复时，Router 都需要在临时目录为每个并发任务预留至少一份完整归档的磁盘空间。大归档还需预留收集、校验和上传时间，按需调整客户端或代理超时。仅导入可信来源的备份，校验和用于发现损坏。
- `--rebalance-interval-secs` 默认为 0，设为正数后周期执行均衡。按表统计各分区编码后行字节，只有能降低 Cell 间负载方差时才移动，跳过显式分区组。预览只汇总各分区字节数。拆分与均衡按页重建整表和本地索引，原地保留的行在所属 Cell 内复制，只有移动的行经过 Router。均衡还会按复制快照复核移动收益。切换目录后仅回收上一代键前缀。早于切换点的历史查询返回 409。

#### 分布式 DDL 中断恢复

建表、删表、全局索引回填、拆分、均衡和归档恢复共享一份持久化任务记录。未发布的写入使用独立物理 ID。目录版本与 PITR 下界一起提交，随后各 Cell 按目录更新本地表定义并清理淘汰的数据。

- 拆分、均衡和全局索引回填复制数据时，普通非事务查询仍可读取原表，无关表可继续读写。写入迁移中的表或全局索引、在交互事务中访问相关表，可能返回 409。批量写入和已暂存写入的事务提交同样检查写集。切换目录前暂停接入并等待已获租约的请求结束。此时历史查询和其他 DDL 可能需要重试。若复制期间已有请求获准进入，默认 Cell 重启后可能需要等原请求租约过期才能接管。
- 任务登记后，持有者每 3 秒续约，租约为 12 秒。存活 Router 每 2 秒检查未完成任务，请求进入时也会检查。接管需要独占租约。目录未提交时清理暂存数据并保留原表，已提交时补齐所有目标 Cell。全部确认后才放行访问。未登记任务的请求仍使用原访问租约，长操作和不可用节点会延长恢复时间。
- 超时或断开连接后，先读取目录并核对实际表、分区与索引，再决定是否重试。若迟迟未恢复，请检查 etcd 多数派、默认 Cell、任务涉及的所有 Cell ID 与路由。恢复原有拓扑后 Router 会重试。不要手工清除任务、租约或数据前缀。升级前中断的旧任务缺少记录，需要人工核对。
- 使用多个 etcd 成员时，Router 依据线性一致读选择可用成员。失去多数派时分布式请求可能返回 503。恢复后对结果未知的 DML 沿用原幂等键重试。Cell 的 `/v1/metrics` 提供未决分布式锁数 `simpledb_dist_pending_locks` 和 GC 下界 `simpledb_dist_gc_safepoint`。故障注入和压力验证见[预生产演练](PREPRODUCTION.md)。

### 6.2 数据面端点

| 方法与路径 | 说明 |
|---|---|
| `POST /v1/query` | 执行单条参数化 SQL 或以分号分隔的多条 SQL，按顺序返回结果 |
| `POST /v1/query/batch` | 1-RTT 管线化批量查询（纯读自动路由 Replica）：`{"queries": [{"sql": "...", "params": [...]}]}` |
| `POST /v1/query/stream` | 真流式 NDJSON 大结果集查询（首行为列元数据，后续每行为一行 JSON 数组） |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE /v1/dump/sessions/{id}` | 固定持久化快照的分批逻辑导出会话：复用 `pin_snapshot` 防 Compaction 回收，按主键/隐式 `_rowid` 游标分页并受批次内存预算约束（默认 64 MiB 查询配额下安全导出大表），会话结束后或空闲超时自动释放快照（Router 自动路由至 Primary） |
| `POST / GET /v1/prepare` · `DELETE /v1/prepare/{stmt_id}` | 服务端 Prepared Statement 缓存注册、列出与释放（Router 自动路由至 Primary） |
| `POST /v1/execute` | 按 `stmt_id` 与 `params` 执行已缓存的 Prepared Statement |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | 获取 OIDC Discovery 公开配置（供 Studio UI PKCE 登录）与查询当前认证主体/RBAC 角色 |
| `POST /v1/tx/begin` | 开启交互式事务：`{"isolation": "repeatable_read", "read_only": false}` → 返回 `tx_id` |
| `POST /v1/tx/commit` | 提交交互式事务：`{"tx_id": "..."}`（支持 `Idempotency-Key`） |
| `POST /v1/tx/rollback` | 回滚交互式事务：`{"tx_id": "..."}` |
| `POST /v1/tx/batch` | 1-RTT 原子批事务：`{"statements": [{"sql": "...", "params": [...]}]}`（支持 `Idempotency-Key`） |
| `GET /v1/health` / `GET /v1/ready` | 节点健康检查与当前 `visible_lsn` / `writer_epoch`（被围栏降级时返回 `503`） |
| `GET /v1/metrics` | Prometheus 文本格式指标 |
| `GET /v1/openapi.json` / `GET /v1/docs` | OpenAPI 3.1 规范与交互式文档页面 |

#### 一次提交多条 SQL

启用 2.0 分布式路由时，单次脚本只支持本地表。包含分区表操作的脚本会在执行首条语句前被拒绝。请单独提交分区表语句，或用 `/v1/tx/batch` 提交支持的分布式 DML。

从 v1.9.3 起，可将多条语句放在同一个 `sql` 字符串里。请先升级数据库节点、路由和客户端 SDK。下面的示例在空库中调用三次 `POST /v1/query`，依次建表并写入数据、替换索引、查询分页和总数。字符串、带引号的标识符和注释中的分号不会分隔语句。

```python
from simpledb_sdk import SimpleDbClient

db = SimpleDbClient("http://127.0.0.1:8000")
db.query('''CREATE TABLE test_multi_sql (
    seq INT PRIMARY KEY, scriptSetId VARCHAR(64), KEY SCRIPT_TASK_ID (scriptSetId)
);
INSERT INTO test_multi_sql VALUES (1, 'a;b'), (2, 'b'), (3, 'c');''')
db.query('''ALTER TABLE test_multi_sql DROP INDEX SCRIPT_TASK_ID;
ALTER TABLE test_multi_sql ADD INDEX SCRIPT_SET_ID (scriptSetId);''')
page, count = db.query('''SELECT seq, scriptSetId FROM test_multi_sql ORDER BY seq LIMIT 2 OFFSET 0;
SELECT COUNT('*') AS `totalCount` FROM test_multi_sql;''').results
assert page.rows == [[1, "a;b"], [2, "b"]]
assert count.columns[0]["name"] == "totalCount" and count.rows == [[3]]
```

- 单条语句仍返回顶层 `columns` 和 `rows`。多条语句的顶层这两个数组为空，`results` 按执行顺序为每条语句保留一个结果，包括建表和写入。顶层 `rows_affected` 为合计值，`lsn` 为最大值，`last_insert_id` 取最后一个非空值。Python DB-API 用 `cursor.nextset()` 切换到下一项。
- 共享一个参数数组。`?` 按整段 SQL 中出现的顺序取值，`$1` 始终引用第一个参数。`USE` 会改变后续语句的当前库。每次最多提交 4096 条非空语句，共享请求超时和结果内存预算，按语句数计入配额。
- 首次报错立即停止，返回原错误码、SQLSTATE 和从 1 开始的 `error.statement_index`。自动提交时，先前成功的写入保留。用相同的 `Idempotency-Key` 和相同请求重试时，已有提交记录的写入不会重复执行，查询会重新读取数据。
- 多条查询默认各自读取快照。分页与总数需要同一快照时，请使用可重复读事务。传入 `X-Tx-ID` 时沿用已有事务，DDL 仍会隐式提交。需要整批 DML 一起回滚时可使用 `/v1/tx/batch`。
- 事务控制和预处理语句请单独发送。流式查询、预处理接口以及批量接口的每一项仍只接收一条语句。表锁仍需在同一 `X-DB-Session-ID` 下执行。

#### `curl` 事务调用示例

```bash
# 1. 单条写入（带幂等键）
curl -sS -X POST http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -H 'X-DB-Tenant: default' \
  -H 'Idempotency-Key: order-create-001' \
  -d '{"sql":"INSERT INTO users (name, profile) VALUES (?, ?)","params":["Carol","{\"city\":\"Beijing\"}"]}'

# 2. 1-RTT 原子转账事务
curl -sS -X POST http://127.0.0.1:8000/v1/tx/batch \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: transfer-001' \
  -d '{
    "statements": [
      {"sql":"UPDATE accounts SET bal = bal - ? WHERE id = ?","params":[100, 1]},
      {"sql":"UPDATE accounts SET bal = bal + ? WHERE id = ?","params":[100, 2]}
    ]
  }'
```

### 6.3 管控面与诊断端点（需携带管理员 Bearer Token）

#### 多租户与 API Key 管控

| 方法与路径 | 说明 |
|---|---|
| `GET /v1/admin/tenants` | 列出所有租户与精确存储占用 |
| `POST /v1/admin/tenants` | 创建租户并返回初始密钥：`{"slug": "acme", "quota": {...}}` |
| `GET / PATCH / DELETE /v1/admin/tenants/{slug}` | 查询 / 更新状态与配额 / 安全删除租户（冻结写入并中止活跃事务） |
| `POST /v1/admin/tenants/{slug}/keys` | 签发租户 API Key：`{"role": "read_write", "rbac_roles": ["app_dml"], "grants": [...]}` |
| `DELETE /v1/admin/tenants/{slug}/keys/{key_id}` | 吊销指定 API Key |
| `GET / POST /v1/admin/tenants/{slug}/roles` · `DELETE .../roles/{role}` | 管理租户自定义库/表级 RBAC 角色（支持 `select`/`insert`/`update`/`delete`/`ddl`/`admin` 权限分离） |
| `POST /v1/admin/compact` | 手动触发存储 Compaction |

#### 实时诊断与在线作业

| 方法与路径 | 说明 |
|---|---|
| `GET /v1/admin/diagnostics/slow-queries?limit=100` | 查询最近慢查询环形缓冲区 |
| `PATCH /v1/admin/diagnostics/config` | 动态调整慢查询阈值：`{"slow_query_threshold_ms": 50}` |
| `GET /v1/admin/diagnostics/locks` | 查看实时锁表快照 |
| `GET /v1/admin/diagnostics/deadlocks` | 查看最近死锁环路记录 |
| `GET /v1/admin/diagnostics/txns` | 查看当前活跃交互式事务列表 |
| `POST /v1/admin/diagnostics/txns/{tx_id}/kill` | 强制查杀指定阻塞事务并唤醒等待者 |
| `GET /v1/admin/diagnostics/audit` | 查询结构化安全与管控审计日志 |
| `GET /v1/admin/jobs/indexes` | 查看在线 `CREATE INDEX` 异步回填任务状态 |

#### Router 动态热加载拓扑（向 Router 端口发起）

| 方法与路径 | 请求体与说明 |
|---|---|
| `GET /v1/router/topology` | 查看全部 Cell、主从健康状态与租户绑定表 |
| `POST /v1/router/cells` | 注册或更新 Cell：`{"cell_id":"cell-2","primary_url":"http://...","replica_urls":["http://..."]}` |
| `PUT /v1/router/cells/{cell_id}/primary` | 热切换主节点（支持单调 `term` 防旧主覆盖）：`{"primary_url":"http://...","term":2}` |
| `POST / DELETE /v1/router/cells/{cell_id}/replicas` | 零重启增删只读副本：`{"url":"http://127.0.0.1:8082"}` |
| `PUT /v1/router/tenants/{slug}/cell` | 将租户路由原子切换至目标 Cell：`{"cell_id":"cell-2"}` |

---

## 7. 命令行工具与备份恢复（CLI / PITR / 迁移）

### 7.1 `simpledb-cli` 逻辑快照导出与幂等导入

`simpledb-cli dump` 通过服务端固定快照会话（`/v1/dump/sessions`）执行无损逻辑导出，具有以下保障：

- **全局一致快照与防回收 Pin**：开始导出时自动选定已持久化的 `durable_lsn`（或校验显式 `--as-of-lsn` 未被 Compaction 回收，否则启动阶段立即报错），复用 `pin_snapshot` 保留快照直至导出完成或空闲超时（服务端默认 60 秒，可通过 `SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS` 调整）。表结构、数据（含 `TEXT`/`BLOB`/离页 `JSON`）、自增号段上界、外键约束、视图与触发器全部从同一 LSN 读取，导出期间并发读写与 Compaction 不影响一致性。
- **分阶段无损恢复（自引用/循环外键 + 自增水位保护）**：备份按 **建表（不含外键，保留主键/唯一键/索引）→ 导入数据 → `ALTER TABLE ... AUTO_INCREMENT = N` 恢复序列水位 → `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ...` 分批校验并恢复外键 → 视图与触发器** 顺序输出（SQL 与 JSONL 均支持）。自引用与跨表循环外键无需手工调整导入顺序，大表外键校验按列裁剪并分批读取以受控在默认 64 MiB 内存配额内，且自增水位只升不降并同步持久化，避免恢复后复用已删除的自增 ID。
- **按主键 / `_rowid` 预算分批**：在存储扫描层限制每批行数与字节数，从上一批最后存储键继续推进（支持复合主键与无显式主键表的内部 `_rowid`），并将扫描、解码与序列化纳入每批内存预算。在默认 64 MiB 查询内存配额下大表导出仅增加批次数而不膨胀峰值内存；若单行本身超预算则明确报告表名和主键/`_rowid`。
- **原子发布备份文件**：先写入目标路径同目录的隐藏临时文件，全部页读取、写入并 `sync_all` 成功后原子重命名为 `--output`；若中途读取失败、快照失效或磁盘写满，自动清理临时文件、释放服务端快照 Pin、保留原有备份文件完好并返回非零退出码。

```bash
# 导出为 SQL 文件（可附加 --as-of-lsn <LSN> 导出历史快照）
./target/release/simpledb-cli dump \
  --url http://127.0.0.1:8000 \
  --tenant acme \
  --api-key "$SIMPLEDB_API_KEY" \
  --format sql \
  --output backup.sql

# 也支持 JSONL 格式导出
./target/release/simpledb-cli dump \
  --url http://127.0.0.1:8000 \
  --format jsonl \
  --output backup.jsonl

# 幂等分批导入（--format auto 自动识别 sql / jsonl）
./target/release/simpledb-cli load \
  --url http://127.0.0.1:8000 \
  --tenant acme-restored \
  --api-key "$TARGET_API_KEY" \
  --input backup.sql \
  --batch-size 100
```

### 7.2 离线时间点恢复（PITR）

非破坏性恢复至全新目标存储路径，支持按精确 LSN 或 RFC 3339 时间戳恢复（同样支持 etcd 模式及无 etcd 时的纯 S3 离线恢复）：

```bash
# 按时间戳恢复
./target/release/simpledb pitr \
  --source s3://my-bucket/cell-1 \
  --target s3://my-bucket/cell-1-restored \
  --cell-id cell-1 \
  --to-time 2026-12-07T10:30:00Z

# 按 LSN 恢复（连接 etcd 协调器时附加 --coord-backend etcd --etcd-endpoints ...）
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-cluster \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1250
```

### 7.3 在线租户时间点克隆（`POST /v1/admin/pitr/clone`）

在运行中集群内直接将某租户在指定历史 `as_of_lsn` 的一致状态安全克隆为新租户（自动 Pin 快照防 GC 并返回新租户 API Key）：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/admin/pitr/clone \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{"source_tenant":"acme","target_tenant":"acme-staging","as_of_lsn":1200}'
```

### 7.4 多 Cell 租户在线迁移（`POST /v1/admin/migrations`）

在保持极短切流停写的前提下，将租户快照 + 增量 Tombstone 同步至目标 Cell 并原子更新 Router 路由（失败自动回滚源租户）：

```bash
# 发起迁移
curl -sS -X POST http://127.0.0.1:8080/v1/admin/migrations \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant_slug": "acme",
    "target_cell_id": "cell-2",
    "target_primary_url": "http://127.0.0.1:9080",
    "router_url": "http://127.0.0.1:8000",
    "target_admin_token": "target-admin-token",
    "router_admin_token": "my-secret-admin-token"
  }'

# 查询迁移进度
curl -sS http://127.0.0.1:8080/v1/admin/migrations/<job_id> \
  -H 'Authorization: Bearer my-secret-admin-token'
```

---

## 8. 多语言 SDK 与 ORM Adapter

全部官方 SDK 均采用**零第三方运行时依赖**设计，统一内置：会话级 `X-DB-Min-LSN` 因果读追踪、UUID v4 `Idempotency-Key` 指数退避重试、交互式事务与 `SAVEPOINT`、流式查询与原生 TLS/mTLS。

### 8.1 Rust SDK（`crates/simpledb-sdk`）

```rust
use simpledb_common::Datum;
use simpledb_sdk::{SimpleDbClient, TxOptions};

let db = SimpleDbClient::builder("http://127.0.0.1:8000")
    .tenant("acme")
    .api_key("smdb_rw_...")
    .build()?;

db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", &[Datum::Int64(1), Datum::Int64(500)]).await?;
// 自动携带 X-DB-Min-LSN 因果路由到已追平 Replica
let res = db.query("SELECT * FROM orders WHERE id = ?", &[Datum::Int64(1)]).await?;

// 闭包事务（遇死锁/冲突自动重试，未提交 Drop 自动回滚）
db.transaction(TxOptions::default(), |tx| async move {
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", &[Datum::Int64(100), Datum::Int64(1)]).await?;
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", &[Datum::Int64(100), Datum::Int64(2)]).await?;
    Ok(())
}).await?;
```

### 8.2 TypeScript / Edge SDK + Drizzle / Prisma（`sdks/typescript`）

兼容 Node 22/24+、Deno、Bun 与 Cloudflare Workers：

```ts
import { SimpleDbClient } from "@simpledb/sdk";

const db = new SimpleDbClient({
  url: "https://127.0.0.1:8000",
  tenant: "acme",
  apiKey: process.env.SIMPLEDB_API_KEY,
});

await db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500]);
const res = await db.query("SELECT * FROM orders WHERE id = ?", [1]);

await db.withTransaction(async (tx) => {
  await tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1]);
  await tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2]);
});
```

- **Drizzle Adapter**：见 [`sdks/typescript/src/adapters/drizzle.ts`](../sdks/typescript/src/adapters/drizzle.ts)
- **Prisma DriverAdapter**：见 [`sdks/typescript/src/adapters/prisma.ts`](../sdks/typescript/src/adapters/prisma.ts)

### 8.3 Python SDK + DB-API 2.0 / SQLAlchemy（`sdks/python`）

纯 Python 3.9+ 标准库实现：

```python
from simpledb_sdk import SimpleDbClient

db = SimpleDbClient(
    "https://127.0.0.1:8000",
    tenant="acme",
    api_key="smdb_rw_...",
    tls_ca_file="/etc/simpledb/ca.crt",
)

db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500])
res = db.query("SELECT * FROM orders WHERE id = ?", [1])

with db.transaction() as tx:
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1])
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2])
```

- **PEP 249 DB-API 2.0**：见 [`sdks/python/simpledb_sdk/dbapi.py`](../sdks/python/simpledb_sdk/dbapi.py)
- **SQLAlchemy Dialect**：见 [`sdks/python/simpledb_sdk/sqlalchemy_dialect.py`](../sdks/python/simpledb_sdk/sqlalchemy_dialect.py)

安装 Python SDK 和 SQLAlchemy 2.x 后，可直接使用 `create_engine("simpledb+http://127.0.0.1:8000/default", pool_pre_ping=True)`。每个物理连接拥有独立 SQL 会话，归还连接池前应显式释放命名锁。

### 8.4 Go SDK（`sdks/go`）

```go
client, err := simpledb.NewClient(simpledb.Config{
    URL:            "https://127.0.0.1:8000",
    Tenant:         "acme",
    APIKey:         "smdb_rw_...",
    CACertPath:     "/etc/simpledb/ca.crt",
    ClientCertPath: "/etc/simpledb/client.crt",
    ClientKeyPath:  "/etc/simpledb/client.key",
})
res, err := client.Query(ctx, "SELECT * FROM users WHERE id = ?", []any{1}, nil)
```

### 8.5 Java SDK（`sdks/java`，JDK 17+）

```bash
cd sdks/java
javac -d build src/main/java/io/simpledb/sdk/*.java src/test/java/io/simpledb/sdk/*.java
SIMPLEDB_URL=http://127.0.0.1:8000 java -cp build io.simpledb.sdk.SimpleDbClientTest
```

---

## 9. 可观测性、安全运维与性能基准

### 9.1 审计外送与 OpenTelemetry 分布式追踪

启动 `primary` / `replica` 时可同时启用三路非阻塞审计导出与 OTLP 链路追踪（`router` 同样支持 `--otlp-traces-endpoint`）：

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --storage s3://my-bucket/cell-1 \
  --slow-query-ms 50 \
  --audit-storage s3://my-bucket/audit-logs \
  --audit-webhook https://siem.example.com/hook \
  --audit-webhook-secret my-hmac-secret \
  --otlp-logs-endpoint http://127.0.0.1:4318/v1/logs \
  --otlp-traces-endpoint http://127.0.0.1:4318/v1/traces
```

- Webhook 外送自动携带 `X-SimpleDB-Signature`（RFC 2104 HMAC-SHA256 签名）。
- 客户端携带 W3C `traceparent` 请求头时，Router 与 Primary/Replica 自动串联父子 Span 并在响应头回传 `X-DB-Trace-Id`。

### 9.2 Prometheus 监控指标

#### 共享对象与协调器计时

在 etcd full 模式下，升主、备节点追赶和恢复按同一 etcd revision 分页读取 WAL 与 manifest 索引。读取遇到端点暂时不可用时，在同一页上有限重试；若 revision 已压缩，则从头重新扫描一次。

在 etcd full 模式下，`storage.wal_upload_concurrency` 默认为 1。设为 2 至 4 时，主库等待前批索引提交的同时可以继续上传后续 WAL 对象。在途 PUT 数受该参数限制。索引按 WAL 序号连续提交，随后推进持久化水位并确认同步事务。控制请求等待前序批次。并发上传且开启自适应收批时，若至少两批正在等待持久化，新批次可等待前批完成，最多等待两个收批间隔且不超过 5 ms，再收取已到达的请求。备库使用相同并发配置时，收到 etcd 通知后会给推送留出 4 ms，定时轮询仍会补齐缺失数据。

后台 GC 与刷盘分开运行。etcd full 模式每次 WAL 扫描只列举一次对象目录，下一次扫描至少间隔 `gc_grace_period_secs` 指定的时间（调度间隔限制在 30 至 300 秒，删除宽限期保持原值）。手动 GC 仍立即扫描。当前 epoch 中尚未发布的尾部对象可能仍在上传，GC 在索引覆盖该序号或 epoch 结束后回收可确认的孤立对象。仅凭对象清单无法判定哪些在途 PUT 已经发布，恢复活动尾部应使用 etcd full 索引，纯对象存储离线 PITR 可使用已核实的提交 LSN。

对象后端支持批量删除时，GC 会在索引裁剪成功后按每组最多 64 个对象回收旧 WAL。失败时逐个重试。`simpledb_wal_timing=debug` 下的 `gc_wal_list`、`gc_wal_delete` 和 `gc_cycle` 分别记录 WAL 列举、删除和整个后台回收周期的毫秒数。

启用 `simpledb_lease_timing=debug` 可分别观察主节点续租的调度延迟、剩余期限、RPC 耗时与结果（`lease_renewal`），以及 etcd 保活耗时和返回的 TTL（`lease_keepalive`）。使用默认 3 秒 TTL 时，etcd 主节点每 250 ms 调度一次续租，保活定时间隔最多 300 ms。本地围栏仍取上次成功续租和保活各自安全期限的较早者。保活在期限后返回时不再延长该期限。

保活请求发出 350 ms 后仍未收到应答时，客户端并行重连，保留先返回的有效流。打开新流时，客户端库已校验首次应答的租约 ID 和正 TTL，但没有暴露 TTL 数值。此时仅按 1 秒的下界计算，并在 50 ms 后再次请求完整 TTL。若主节点续租事务在 350 ms 内未返回，保留原请求并在相同的安全期限内重试（`lease_retry`）。最多同时等待两个请求，采用先到的事务结果。重试不会推迟隔离时限，仍以首次发送时间计算新期限。每次更新都校验所有权、任期和上一版租约。迟到的请求不能回退租约序号，失去多数派后仍按原期限隔离。

使用 etcd 租约的主节点在开始提交 WAL 及收到持久化响应时都核对保活和主节点续租的安全期限。存储层绑定当前租约的实时期限，普通读写可以直接读取两个单调时钟期限。停止保活、撤销或替换该租约会使已绑定的期限永久失效。流式大事务在提交时间戳标记时也会检查期限，删除租户需要在清单写入返回后再检查一次。即使后台定时器调度延迟，过期响应也不能确认事务或让失效的主节点继续写。已发往多数派的请求仍可能成功，客户端遇到超时或隔离错误后应按业务 ID 对账或使用幂等重试。

设置 `RUST_LOG=simpledb_wal_timing=debug` 可按 `wal_seq` 关联普通同步批次的收批、入队至排序、编码、内存应用、持久化线程排队、对象 PUT、etcd 索引提交与服务端唤醒时间（微秒）。收批包含在最老请求的排序等待内，对象 PUT 与索引耗时包含在持久化耗时内。重试会产生额外的尝试记录，客户端往返时间需在客户端测量。

访问任意节点的 `GET /v1/metrics`，重点关注：
- `simpledb_tenant_queries_total` / `simpledb_tenant_writes_total` / `simpledb_tenant_rate_limited_total` / `simpledb_tenant_approx_storage_bytes` / `simpledb_tenant_memory_bytes_in_use`
- `simpledb_slow_queries_total` / `simpledb_deadlocks_total` / `simpledb_held_locks` / `simpledb_auth_failures_total`
- `simpledb_visible_lsn` / `simpledb_writer_epoch` / `simpledb_active_txns`
- `simpledb_block_cache_hits_l1_total` / `simpledb_block_cache_hits_l2_total` / `simpledb_block_cache_misses_total`
- `simpledb_audit_exported_total` / `simpledb_audit_dropped_total`

### 9.3 多云对象存储、QoS 治理与细粒度 RBAC / OIDC SSO（v1.3）

#### 1. 多云对象存储 URI（Apache OpenDAL 0.59）
除 `memory://`、`file:///path`、`s3://bucket/prefix` 外，v1.3.0 原生支持：
- **Google Cloud Storage**：`gs://my-bucket/cell-1`（支持 `GOOGLE_APPLICATION_CREDENTIALS` / `GCS_ENDPOINT` / `?credential_path=...`）
- **Azure Blob Storage**：`azblob://my-container/cell-1`（支持 `AZURE_STORAGE_ACCOUNT_NAME` / `AZURE_STORAGE_ACCOUNT_KEY` / `AZURE_STORAGE_SAS_TOKEN`）
- **阿里云 OSS**：`oss://my-bucket/cell-1?endpoint=https://oss-cn-hangzhou.aliyuncs.com`（支持 `OSS_ACCESS_KEY_ID` / `OSS_ACCESS_KEY_SECRET`）
- **Cloudflare R2**：`r2://my-bucket/cell-1?account_id=<id>`（支持 `CLOUDFLARE_ACCOUNT_ID` / `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY`）

#### 2. 多租户 QoS 与 Compaction I/O 限速
- **内存与超时配额**：创建/更新租户时可在 `quota` 中设置 `max_query_memory_bytes`（默认 64 MiB）、`max_tenant_memory_bytes`（默认 256 MiB）、`max_query_timeout_ms`（默认 30s），防止单条大查询拖垮集群。
- **后台 Compaction I/O 限速**：启动节点时传入 `--compaction-io-limit-bps 67108864`（或环境变量 `SIMPLEDB_COMPACTION_IO_LIMIT_BPS` / JSON 配置 `storage.compaction_io_limit_bytes_per_sec`），平滑限制后台合并带宽，保障在线 P99 延迟。

#### 3. 库/表级 RBAC 与 OIDC/JWT SSO
- 在节点配置 `simpledb.json` 中启用 `oidc`（支持 `HS256`、`RS256`、`ES256` 与自动 JWKS 缓存刷新）；
- 通过 `POST /v1/admin/tenants/{slug}/roles` 定义库/表通配权限角色（如 `public_*` 只读、`app.*` DML、`app.*` DDL 独立分离），签发绑定 `rbac_roles` 的 API Key 或通过 OIDC JWT `roles` Claim 映射权限；
- 打开 **SimpleDB Studio (`/ui`)** 连接弹窗，可切换 **OIDC SSO / JWT** 模式一键发起 PKCE S256 登录或粘贴 JWT，顶栏自动展示当前认证主体与角色。

### 9.4 内置性能压测工具

#### 1. 进程内引擎微基准（测试 SQL / SST / JSON 倒排 / JSON Schema / 窗口 / 外键 / Spill / 子查询）

```bash
./target/release/simpledb bench-inproc --rows 500 --iters 50000
```

#### 2. 真实 HTTP 集群压测（支持 `point-read`、`point-write`、`oltp-rw`、`oltp-batch`、`bank-transfer`、`json-oltp`）

```bash
# 混合 80/20 读写压测（32 并发，10 秒）
./target/release/simpledb-cli bench \
  --url http://127.0.0.1:8000 \
  --workload oltp-rw \
  --concurrency 32 \
  --duration-secs 10 \
  --durability sync

# 高吞吐批管线读压测（每批 100 条）
./target/release/simpledb-cli bench \
  --url http://127.0.0.1:8000 \
  --workload oltp-batch \
  --concurrency 32 \
  --duration-secs 10 \
  --batch-size 100
```

### 9.5 常见问题排查（FAQ）

| 现象 | 排查建议 |
|---|---|
| 编译时报 `Could not find protoc` | 安装 `protobuf`（macOS：`brew install protobuf`；Linux：`apt install protobuf-compiler`）并确保 `protoc` 在 `PATH` 中，或通过 `PROTOC=/path/to/protoc` 指定路径。 |
| 写请求返回 `503 WriterFenced` / 健康检查 `503` | 当前节点因租约过期或更高 `term`/`writer_epoch` 节点升主已被安全围栏，检查 Router 拓扑（`GET /v1/router/topology`）并将写流量指向新 Primary。 |
| 开启 `--auth-enabled` 后请求报 `401` | 数据面需通过 `POST /v1/admin/tenants` 创建租户获取 API Key（`Authorization: Bearer <key>`），管理接口需传入与 `--admin-token` 一致的 Bearer Token。 |
| `X-DB-Read-Preference: replica` 报 `503` | 当前 Cell 没有健康且追平至 `X-DB-Min-LSN` 的 Replica，可改用默认 `auto`（自动安全回退 Primary）或检查副本复制状态。 |

---

## 10. 分布式分区表、跨分片 2PC 事务与全局 SQL（v2.0）

SimpleDB v2.0 在完全兼容原有单 Cell 非分区表的基础上，通过 **`simpledb router --distributed`** 与 **`simpledb-tso`** 全局时钟服务，原生支持跨多 Cell 的单表水平扩展、强原子跨分片 2PC 事务与透明全局 SQL。

### 10.1 启动分布式多 Cell 集群

1. 依次启动 3 个独立 Cell 的 Primary（生产建议搭配 etcd v3 协调器与自动升主 Replica）：

```bash
for i in 1 2 3; do
  ./target/release/simpledb primary \
    --listen 127.0.0.1:$((8080 + i)) \
    --cell-id cell-$i \
    --storage file:///tmp/smdb-dist/cell-$i \
    --admin-token dist-secret &
done
```

2. 启动开启分布式模式的无状态 Router（可选启用 `--async-commit`、`--rebalance-interval-secs`、`--pitr-retention-secs` 或独立 `--tso-endpoint`）：

```bash
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8081 \
  --admin-token dist-secret \
  --distributed \
  --async-commit \
  --pitr-retention-secs 300
```

3. 动态注册其余 Cell 到 Router 拓扑（无需重启）：

```bash
curl -s -X POST http://127.0.0.1:8000/v1/router/cells \
  -H 'Authorization: Bearer dist-secret' -H 'Content-Type: application/json' \
  -d '{"cell_id":"cell-2","primary_url":"http://127.0.0.1:8082","replica_urls":[]}'

curl -s -X POST http://127.0.0.1:8000/v1/router/cells \
  -H 'Authorization: Bearer dist-secret' -H 'Content-Type: application/json' \
  -d '{"cell_id":"cell-3","primary_url":"http://127.0.0.1:8083","replica_urls":[]}'
```

> 生产高可用推荐搭配 3 节点 etcd v3（`--coord-backend etcd --etcd-endpoints ...`）并部署至少 2 个无状态 Router；也可通过 `simpledb tso --listen ...` 独立部署高可用 TSO 服务。完整多进程故障演练流程见 [预生产演练文档](PREPRODUCTION.md)。

### 10.2 分区表 DDL、在线分裂与全局唯一索引

```sql
-- 1. HASH / RANGE 分区建表（支持 PARTITION GROUP 共置以加速同构 Join）
CREATE TABLE accounts (
  id BIGINT PRIMARY KEY,
  email VARCHAR(128) NOT NULL,
  balance BIGINT NOT NULL
) PARTITION BY HASH(id) PARTITIONS 12;

CREATE TABLE orders (
  id BIGINT PRIMARY KEY,
  region VARCHAR(32) NOT NULL,
  amount DECIMAL(18, 2) NOT NULL
) PARTITION BY RANGE(id) (
  PARTITION p0 VALUES LESS THAN (1000000),
  PARTITION p1 VALUES LESS THAN MAXVALUE
);

-- 2. 创建全局唯一二级索引（自动在线回填，并通过 2PC 与基表原子维护）
CREATE GLOBAL UNIQUE INDEX uq_accounts_email ON accounts (email);

-- 3. 查看分区分布与分布式执行计划
SHOW PARTITIONS FROM accounts;
EXPLAIN DISTRIBUTED SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region ORDER BY SUM(amount) DESC LIMIT 10;

-- 4. 在线分区分裂（自动迁移新代数据，支持零拷贝 SST 裁剪）
ALTER TABLE orders SPLIT PARTITION p0 AT (500000)
  INTO (PARTITION p0_left, PARTITION p0_right ON CELL 'cell-3');
```

### 10.3 跨分片强原子 2PC / Async Commit 与透明全局 SQL

用 `EXPLAIN DISTRIBUTED` 检查多表计划。对于逗号分隔的内连接，规划器能从 WHERE 中提取列间等值条件并选择连接顺序。对于按等值键关联的单一 `MIN`、`AVG` 或 `SUM` 标量子查询，规划器可先分组再左连接。关联 `EXISTS` 和 `NOT EXISTS` 可以在等值键之外增加两侧列的 `<>` 比较。

通用关系计划分批接收 Cell 过滤和裁列后的数据。Router 可将连接和分组的中间数据写入本地临时文件，执行时需为临时目录预留空间。单个分区执行上下文的临时文件总量上限为 1 GiB。数据严重偏斜或最终排序结果过大时，查询仍可能触发内存配额。

- **原子批量事务（`/v1/tx/batch`）**：单 Cell 自动走 **1PC 快速路径**；跨 Cell 自动走 **1-RTT Async Commit** 或 **经典 2PC**，并支持跨 Router `Idempotency-Key` 幂等重放与异常崩溃后的锁自动恢复。
- **交互式分布式事务（`POST /v1/tx/begin` → `gtx:`）**：支持 `repeatable_read`、`strict_snapshot` 与 `read_committed`（多语句 `READ COMMITTED` 按键记录首个 `conflict_ts`，既避免跨 key 误冲突又保留同 key 丢失更新检测）。
- **因果分布式副本读**：写响应返回 `X-DB-Global-Ts`，后续读请求携带 `X-DB-Min-LSN` 与 `X-DB-Read-Preference: replica|replica_prefer` 即可在副本 SafeTs 追平后无锁服务。
- **自动/手动均衡与全局 PITR**：
  - 分区均衡预览与执行：`POST /v1/router/distributed/rebalance`（`{"tenant":"default","dry_run":true|false}`）；
  - 全局多 Cell 快照归档与按全局时间戳恢复：`POST /v1/router/distributed/backup` 与 `POST /v1/router/distributed/restore`（配合 `X-DB-As-Of-LSN`）。
