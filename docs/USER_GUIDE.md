# SimpleDB 使用说明文档

**中文版** | [English](USER_GUIDE_EN.md)

> **SimpleDB** 是一款基于 Rust（Edition 2024）构建的云原生多租户 OLTP SQL 与 JSONB 数据库，零外部协调器（无 etcd），同一二进制支持**单机模式（`standalone` / `primary`）**与**原生 Multi-Raft 分布式集群模式（`server` / `cluster`）**。底层以对象存储（S3 / GCS / Azure / OSS / R2 / 本地文件系统 / 内存，经由 Apache OpenDAL）作为统一持久与灾备层，原生支持水平分区表（`HASH` / `KEY` / `RANGE`）、跨分片 Percolator 2PC 与 Async Commit 强一致事务、全局二级/唯一索引、透明分布式 SQL、JSONB 倒排索引、时间点恢复（PITR）与多语言零依赖 SDK。

---

## 目录

1. [系统架构与核心概念](#1-系统架构与核心概念)
2. [环境准备与编译构建](#2-环境准备与编译构建)
3. [快速上手（30 秒本地体验）](#3-快速上手30-秒本地体验)
4. [单机与 Multi-Raft 集群部署（TLS / mTLS / Kubernetes）](#4-单机与-multi-raft-集群部署tls--mtls--kubernetes)
5. [SQL 功能与高级特性指南](#5-sql-功能与高级特性指南)
6. [HTTP/JSON 协议与完整 API 参考](#6-httpjson-协议与完整-api-参考)
7. [命令行工具与备份恢复（CLI / PITR / Multi-Raft 灾备）](#7-命令行工具与备份恢复cli--pitr--multi-raft-灾备)
8. [多语言 SDK 与 ORM Adapter](#8-多语言-sdk-与-orm-adapter)
9. [可观测性、安全运维与性能基准](#9-可观测性安全运维与性能基准)
10. [Multi-Raft 分布式分区表、跨分片 2PC 事务与全局 SQL](#10-multi-raft-分布式分区表跨分片-2pc-事务与全局-sql)
11. [SimpleDB Studio 控制台（Console UI）](#11-simpledb-studio)

---

## 1. 系统架构与核心概念

SimpleDB 通过统一的 `simpledb` 二进制提供两种部署形态，均不依赖 etcd 或独立路由/时钟服务：

```mermaid
flowchart LR
    Client["App / SDK / simpledb-cli / Studio"] -->|HTTP/2 + TLS/mTLS| Single["单机模式\nsimpledb standalone / primary\nSQL · MVCC · LSM"]
    Client -->|HTTP/2 + TLS/mTLS| Raft["Multi-Raft 集群\nsimpledb server × N\nMeta Raft + Data Raft + 2PC"]
    Single -->|WAL / SST v4.1 PAX / Manifest| S3["Object Storage / LocalFS\n(S3 / GCS / Azure / OSS / R2 / file:// / memory://)"]
    Raft -->|SST v4.1 PAX / S3 恢复根 & 增量归档| S3
```

### 核心组件角色

| 命令 / 组件 | 职责 |
|---|---|
| **`simpledb standalone`** | 单进程开箱即用模式，直接基于 `memory://`、`file://` 或云对象存储提供完整 SQL、MVCC 事务、RBAC/OIDC 与嵌入式 Studio UI (`/ui`)。 |
| **`simpledb primary`** | 生产级单机服务，支持完整 `--config simpledb.json` 配置、二级磁盘缓存、外部审计外送、OpenTelemetry 追踪与 TLS/mTLS。 |
| **`simpledb server`** | 原生 Multi-Raft 融合节点进程，内嵌 SQL 引擎、分布式规划与 Percolator 2PC 协调器、Meta Raft 组（目录/TSO/路由/GC/成员调度）与多个 Data Raft 组（本地 Raft Engine 持久化 + S3 备份）。 |
| **`simpledb cluster`** | Multi-Raft 集群运维工具，涵盖清单校验（`validate-native`）、状态观测（`native-status`）、成员变更（`membership`）、历史水位管理（`gc-native`）、归档检查（`inspect-archive`）、退役（`retire-native`）与全簇 S3 重建（`restore-native`）。 |
| **`simpledb-mysql-proxy` / `simpledb mysql-proxy`** | 独立无状态 MySQL 线协议 v10 代理（支持 `mysql` CLI 及主流 MySQL 驱动、文本/二进制预处理协议、`caching_sha2_password`/TLS/RSA-OAEP、Native Multi-Raft `/v1/identity` 代次绑定与 `--require-native`、`/health`/`/ready`/`/metrics` 管理端口）。 |
| **`simpledb pitr` / `wal-export`** | 单机对象存储卷的离线流式时间点恢复（按 LSN 或 RFC 3339 时间戳）与本地追加 WAL 导出工具。 |

### 存储 URI 规范（`--storage`）

| URI 格式 | 说明 | 相关环境变量 |
|---|---|---|
| `memory://` | 纯内存存储（适用于开发与基准测试） | 无 |
| `file:///path/to/dir` | 本地文件系统对象存储，需支持文件与目录的 `fsync`。原子写入后若父目录同步失败，即使文件已可见也会返回存储错误。 | 无 |
| `s3://bucket/prefix` | AWS S3 或兼容 S3 协议对象存储（如 MinIO / R2） | `AWS_REGION`（默认 `us-east-1`）、`AWS_ENDPOINT_URL`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`S3_VIRTUAL_HOST_STYLE=1` |
| `gs://bucket/prefix`（或 `gcs://`） | Google Cloud Storage | `GOOGLE_APPLICATION_CREDENTIALS`、`GCS_CREDENTIAL_PATH`、`GCS_ENDPOINT`、`STORAGE_EMULATOR_HOST` |
| `azblob://container/prefix` | Azure Blob Storage | `AZURE_STORAGE_ACCOUNT_NAME`、`AZURE_STORAGE_ACCOUNT_KEY`、`AZURE_STORAGE_SAS_TOKEN`、`AZURE_STORAGE_ENDPOINT` |
| `oss://bucket/prefix` | 阿里云 OSS | `OSS_ENDPOINT`、`OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET`、`OSS_SECURITY_TOKEN` |
| `r2://bucket/prefix` | Cloudflare R2 | `CLOUDFLARE_ACCOUNT_ID`（或 `R2_ACCOUNT_ID`）、`R2_ACCESS_KEY_ID`、`R2_SECRET_ACCESS_KEY`、`R2_ENDPOINT` |

---

## 2. 环境准备与编译构建

### 依赖要求

- **Rust 工具链**：支持 Rust Edition 2024（`rustc >= 1.85`，建议使用最新 stable toolchain）。
- **构建工具**：需安装 `protobuf-compiler`、`libprotobuf-dev`、`cmake` 与标准 C 编译工具链（用于编译 `raft-proto` 与 `aws-lc-rs`）。运行时**无需**部署 etcd 或任何外部协调服务。

### 编译发布版本

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb

# 编译统一服务端 (simpledb)、客户端工具 (simpledb-cli) 与 MySQL 协议代理 (simpledb-mysql-proxy)
cargo build --release --locked --bin simpledb --bin simpledb-cli --bin simpledb-mysql-proxy

# 查看生成的可执行文件
ls -lh target/release/simpledb target/release/simpledb-cli target/release/simpledb-mysql-proxy
```

---

## 3. 快速上手（30 秒本地体验）

### 第一步：启动单机实例（`standalone`）

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo
```

该命令会在单进程内直接拉起监听 `127.0.0.1:8000` 的完整 SQL 服务、Studio Web 控制台（`http://127.0.0.1:8000/ui`）与交互式 OpenAPI 3.1 文档（`http://127.0.0.1:8000/v1/docs`）。若只需纯内存体验，将 `--storage` 设为 `memory://`。

想先在浏览器里试用 SQL，可以打开 [Studio 控制台使用指南](#11-simpledb-studio)，在新标签页中运行一条无需建表的查询。使用命令行请继续下一步。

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

-- 写入后自动携带 X-DB-Min-LSN 保证因果读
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

## 4. 单机与 Multi-Raft 集群部署（TLS / mTLS / Kubernetes）

### 4.1 生产单机部署（`simpledb primary`）

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id node-1 \
  --storage file:///var/lib/simpledb/data \
  --cache-dir /var/cache/simpledb/l2 \
  --group-commit-ms 5 \
  --auth-enabled \
  --admin-token my-secret-admin-token
```

> **S3 存储示例**：将 `--storage` 替换为 `s3://my-bucket/simpledb/node-1`，并导出 `AWS_REGION`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`（使用 MinIO/R2 时额外设置 `AWS_ENDPOINT_URL`）。也支持 `--config simpledb.json` 加载完整配置文件并由 CLI 参数按字段覆盖。

### 4.2 原生 Multi-Raft 分布式集群部署（3+ 节点）

高可用与水平扩展统一由原生 Multi-Raft 集群提供（每组 3 个持久化投票副本，零外部 etcd 依赖）：

```bash
# 1. 离线校验集群配置清单（参考 deploy/native/cluster.example.json）
./target/release/simpledb cluster validate-native --file deploy/native/cluster.example.json

# 2. 生成 32 字节集群内部 HMAC 密钥
head -c 32 /dev/urandom > /etc/simpledb/peer.key

# 3. 首次建群在各节点分别执行（带上 --bootstrap；后续重启请去掉 --bootstrap）
./target/release/simpledb server \
  --file /etc/simpledb/cluster.json \
  --node-id 1 \
  --store /var/lib/simpledb/node-1 \
  --peer-key /etc/simpledb/peer.key \
  --bootstrap

# 4. 查询各 Raft 组实时任期、Leader、应用进度与 S3 保护水位
./target/release/simpledb cluster native-status \
  --file /etc/simpledb/cluster.json \
  --node-id 1 \
  --peer-key /etc/simpledb/peer.key
```

Multi-Raft 集群支持两种 S3 灾备模式（在集群清单 `dr.mode` 中指定）：
- **`balanced`**（默认）：多数派 Raft 日志同步持久化后立即确认写入，后台异步归档至 S3；
- **`strict`**：等待 S3 恢复根持久化确认后再对外应答，全量本地盘损毁时实现 RPO=0。

完整建群、恢复边界、成员变更、滚动升级与全毁重建说明见 [原生 Multi-Raft 集群指南](NATIVE_CLUSTER.md)。

### 4.3 TLS 1.3 与 mTLS 双向认证

单机与 Multi-Raft 节点均原生支持 `rustls` TLS 1.3 与客户端证书校验（mTLS）：

- **单机 SQL 监听证书**（`standalone` / `primary`）：
  - `--tls-cert /path/to/server.crt`
  - `--tls-key /path/to/server.key`
  - `--tls-client-ca /path/to/ca.crt`（提供该参数即强制校验客户端证书）
- **Multi-Raft 节点证书**（`server` / `cluster`）：
  - `--sql-tls /run/secrets/sql-tls.json`（对外 SQL HTTPS/mTLS 配置）
  - `--peer-tls /run/secrets/peer.json`（集群内部 Raft 与 RPC 双向 mTLS，生产非回环地址强制要求）
- **客户端 CLI 证书**（`simpledb-cli`）：
  - `--tls-ca /path/to/ca.crt`、`--tls-client-cert /path/to/client.crt`、`--tls-client-key /path/to/client.key`

### 4.4 Kubernetes 部署（原生 Multi-Raft）

仓库根目录提供了多阶段 [Dockerfile](../Dockerfile)，并在 [deploy/native/k8s/](../deploy/native/k8s/) 中提供基于 StatefulSet 的生产级 Multi-Raft K8s 编排模板与自动化运维工具 `native_ops.py`。完整宿主机台账、证书 Secret 配置、扩缩容与受控滚动升级步骤请参见 [原生集群部署和受控升级手册](NATIVE_OPERATIONS.md)。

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

普通单机非分区表的 `CREATE INDEX` 默认三阶段并发回填（`WriteOnly` 双写 → 分批 `Shared` 锁回填 → `Ready` 生效），不阻塞常规读写。若希望异步提交索引回填任务，请求时携带 HTTP 头 `X-DB-Async-DDL: true`，并通过 `GET /v1/admin/jobs/indexes` 查询回填进度。Multi-Raft 分区表需使用同步 DDL 或 `CREATE GLOBAL [UNIQUE] INDEX`（不走单机异步在线回填路径）。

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

`CREATE TEMPORARY TABLE` 和 `DROP TEMPORARY TABLE` 不会隐式提交事务，回滚也不会撤销临时表的创建或删除。`CREATE TEMPORARY TABLE ... AS SELECT` 可以读取当前事务尚未提交的修改。对临时表执行的 `INSERT`、`REPLACE`、`UPDATE` 和 `DELETE` 支持事务回滚和保存点。撤销这些修改所需的内存计入会话和租户配额。通过 HTTP 访问时，请在同一会话内沿用当前事务 ID。另一事务在写入者结束前读写同一临时表的行会收到错误 1205。

`CREATE TABLE ... LIKE` 优先复制当前会话的同名临时表结构。临时表同时检查主键和唯一索引。若多个键分别与不同的行冲突，`REPLACE` 会删除所有冲突行再插入一行。`INSERT ... ON DUPLICATE KEY UPDATE` 则更新匹配行，并检查更新后的约束。指定 `AUTO_INCREMENT=42` 时首个自动分配的 ID 为 42。删除行或回滚成功的语句不会回收已分配的 ID，`TRUNCATE TABLE` 将下一个 ID 重置为 1。自增范围耗尽时返回错误 1264。

同一数据库中，当前会话的临时表优先于同名持久表。此规则适用于 Native 查询、`SHOW INDEX`、`SHOW PARTITIONS`，以及 `UPDATE ... JOIN ... ON` 和 `DELETE ... JOIN ... ON` 的源表与目标表。已有持久视图仍读取其定义中的持久表。创建持久视图时不能引用临时表。

若持久表上的触发器在联表写入期间修改了同一语句使用的临时表，整条语句会回滚并返回 1235。一次联表写入也不能用多个目标别名修改同一张临时表。

临时表不支持 `ALTER TABLE`、创建或删除索引、重命名索引、创建触发器和显式 `ANALYZE TABLE`。这些操作返回 1235，保留同名持久表。单独的 `RENAME TABLE` 按 MySQL 语义操作持久表。若 `/v1/tx/batch` 在清空临时表后失败，会恢复清空前的行和自增序列。批次内在首次清空前已成功分配的 ID 仍然消耗。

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
- 锁可一次指定当前库的多张表。READ 允许共享读、禁止写，WRITE 允许持有者读写并阻止其他会话读写。锁定需要 SELECT 权限，WRITE 还需要 INSERT 权限。锁定前等待已有写事务结束，之后冲突访问返回 1205。新的锁集合替换原集合。解锁、会话 SQL 执行失败、关闭或空闲过期会释放表锁。锁限当前服务节点，节点切换或重启后不继承锁，已有快照读取可继续。恢复期间将相关读写定向到同一节点。

`SHOW TABLE STATUS [LIKE 'logs']` 分页扫描当前可见的键值对，包括事务自己的写入。大小为逻辑编码字节数，不含历史版本、WAL、压缩和文件开销。大库可使用 LIKE 缩小范围。单表行数超出 `max_scan_rows` 时以下四项均返回 SQL NULL，执行超时或存储异常会报错。

| 字段 | 计算口径 |
|---|---|
| `Rows` | 可见数据行数 |
| `Data_length` | 行及外置 BLOB 的键和值字节数，含主键 |
| `Index_length` | 二级索引和倒排索引的键和值字节数 |
| `Avg_row_length` | 数据大小除以行数，向下取整，空表为 0 |

总大小为 `Data_length + Index_length`，指标为 NULL 时总大小也应记为未知。

### 5.6 CBO 统计信息、高级 Join、子查询去关联与 MySQL 高频语法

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
| `Authorization: Bearer <token>` | 请求 | 数据面传租户 API Key；`/v1/admin/*` 传 `--admin-token`。 |
| `X-DB-Tenant` | 请求 | 租户 Slug（默认 `default`；仅允许小写 ASCII 字母、数字、`_`、`-`，最长 64 字符）。 |
| `X-DB-Database` | 请求 | 目标数据库名（默认 `default`）。 |
| `X-Tx-Id` | 请求 | 交互式事务 ID。 |
| `Idempotency-Key` | 请求 | 写请求或事务提交的幂等键。在回执有效期内，同键同载荷可返回原结果。查询和批量事务接口拒绝同键不同载荷的请求，回执校验失败时返回 HTTP `400`。 |
| `X-DB-Min-LSN` | 请求 | 因果一致性水位（Read-Your-Writes）。 |
| `X-DB-As-Of-LSN` | 请求 | 历史时间旅行快照 LSN（支持历史 Schema 一致性读取）。 |
| `X-DB-Cluster-UUID` / `X-DB-Generation` | 请求/响应 | Multi-Raft 集群身份与代际绑定头（通过 `GET /v1/identity` 发现，代际不匹配返回 `409 GENERATION_MISMATCH`）。 |
| `X-SimpleDB-Tx-Id` | 请求/响应 | 写事务回执标识，可通过 `GET /v1/tx/status/{tx_id}` 对结果未知的提交做原子查证。 |
| `X-DB-Durability` | 请求 | 持久化级别：`sync`（默认，WAL/Raft 落盘后应答）或 `async`（内存确认并异步串行落盘）。 |
| `X-DB-Async-DDL` | 请求 | 设为 `true` 时，`CREATE INDEX` 立即返回并在后台异步回填。 |
| `X-DB-Timeout-Ms` | 请求 | 整个查询请求的超时（毫秒），也可通过请求体 `timeout_ms` 指定。可用 `/*+ MAX_EXECUTION_TIME(N) */` 缩短单条语句的限时。 |
| `traceparent` / `X-DB-Trace-Id` | 请求/响应 | W3C 分布式链路追踪透传与返回 Trace ID。 |
| `Accept: application/x-simpledb-bin` | 请求 | 可选的紧凑二进制响应协商头。对 `/v1/query` 与 `/v1/execute` 单条成功结果返回紧凑内联编码；错误、多语句脚本或旧版服务端自动回退 JSON（`simpledb-mysql-proxy` 默认启用）。 |
| `X-DB-No-Receipt` | 请求 | 设为 `1` 且未指定 `X-Client-Tx-Id` / `Idempotency-Key` 时，跳过合成事务回执写入以降低非幂等写入放大（Native 集群下 `simpledb-mysql-proxy` 默认启用；需要 `/v1/tx/status/{tx_id}` 查证时请勿设置）。 |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | 响应 | 当前响应对应的 LSN、节点角色与耗时（ms）。 |

自动提交写入、预处理写入、批量事务和读写事务提交返回的 `X-SimpleDB-Tx-Id` 可用于查证原提交，即使写入匹配了 0 行。每笔独立提交应使用不同的事务 ID。命中幂等回执时，响应带有 `X-Idempotency-Replayed: true`，并沿用首次提交时记录的事务 ID。重试时传入的新 ID 不会产生第二笔提交。旧回执未保存事务 ID 时，重放响应省略该头。

事务状态回执从生成起有效 5 分钟。遇到提交结果未知时，尽快用原 `X-SimpleDB-Tx-Id` 查证。`committed` 返回 `commit_lsn`，`expired` 表示回执已过期，`not_found` 表示当前未查到回执。后两种状态都不能证明事务已回滚。请结合原幂等键和业务数据核对，避免重复写入。

单机在线建索引的同步回执对应索引进入 `Ready` 的提交。异步回执对应建索引任务被接受的提交。通过 `GET /v1/admin/jobs/indexes` 确认后台回填结果。

没有绑定参数的简单单表点查、更新和删除可以复用执行计划。例如，`SELECT n FROM slots WHERE id=1` 和 `SELECT n FROM slots WHERE id=22` 仅在末尾整数等值条件上不同。解析器确认该位置是点操作的查找值后，执行器每次单独绑定本次的值，仍按租户、数据库和表结构版本校验计划。事务批次中的每条语句也适用这一优化。显式参数与预处理语句沿用原调用方式。

带有简单整数比较条件的 `SELECT` 也可复用解析结果。例如，`WHERE n=4 AND id>=2 ORDER BY id LIMIT 1` 中的两个整数每次单独绑定，排序和条数限制保持原样。只有在解析树确认每个替换位置都是 `WHERE` 内列比较的右操作数时才复用。包含引号、注释或其他数值类型的条件交给原解析路径处理。

主键定位的单列更新还会检查是否能直接修改已解码的行内值。仅当表没有生成列或 JSON 列、所有二级索引都是不依赖目标列的普通 B 树、行结构完整且全部行内存储时，才复用未变的列并跳过索引键重算。新增索引或表结构变化后重新判断。行锁、冲突检查、类型转换、非空约束和事务回滚沿用原有规则。

非锁定的主键或二级索引有序扫描可以下推行数限制时，首批最多读取结果所需的键数，包含偏移量。过滤后行数不足时，在同一个快照上从上一次读取的位置继续扫描。所有分页共用扫描行数与内存配额。

优化器优先使用已有表统计中的总行数。只有缺少统计时，才会从内存表和 SST 估算总行数。当单侧范围超出采样直方图边界时，优化器会按至少一个样本的权重估计选择率，降低持续追加数据时误选大范围扫描的概率。

请求分流时，SELECT 和 WITH 语句在一次词法扫描中检查锁定读、LAST_INSERT_ID 和公共表表达式中的写操作。普通注释可以出现在锁定子句的关键词之间。引号内的内容和点号后的列名不会被当作锁定关键词。

点查发现可见版本后，会跳过最大时间戳不超过该版本的 L0 文件。删除标记也参与判断，历史快照仍可读到当时的值。

Primary 上的普通自动提交 `SELECT` 可以在最新的可读快照上完成，即使更晚的同步提交仍在落盘。`X-DB-LSN` 对应该查询实际读取的快照。携带 `X-DB-Min-LSN` 时，快照至少达到指定水位。`X-DB-As-Of-LSN` 仍指定确切快照。通过配置 `storage.readable_snapshots=false` 可恢复读取最新应用快照后等待持久化的路径。

Primary 在为事务分配提交 LSN 前检查 WAL 队列。默认最多允许 1,024 笔待写事务、全局约 64 MiB 和每租户约 32 MiB 的待处理写入。最老待写入超过 1 秒时暂停接纳新事务并返回可重试的 `503`。可以通过 `storage.wal_max_pending_transactions`、`wal_max_pending_bytes`、`wal_max_pending_tenant_bytes` 和 `wal_max_pending_age_ms` 调整，年龄设为 `0` 时跳过年龄检查。单笔大型事务可以占用整个相关字节预算并维持原子性。异步确认后预算仍保留到持久化结束。自适应合批从上一次同步批次发出时开始计时，空闲后的首笔写入可以立即发出。有前一批仍在落盘时，等待其完成的时间由 `group_commit_interval_ms` 限制，最多 5 ms。`storage.adaptive_group_commit=false` 恢复固定的同步合批等待。

在原生 Multi-Raft 集群中，每个数据组分别维护待处理请求与编码体积准入上限，并在切主、S3 恢复或锁冲突时返回可重试错误或通过 `POST /v1/recovery/lookup` / `GET /v1/tx/status/{tx_id}` 核对结果。持续过载时仍会返回 `503`。

指标 `simpledb_wal_admission_rejected_oldest_age_total` 统计笔数、全局字节和租户字节均有余量，但因最老待写事务达到时限而被拒绝的请求。它是 `simpledb_wal_admission_rejected_total` 的子集。在待写事务数量很少时，连续多个慢同步批次也可能让最老事务的累计等待超过时限。可同时观察 `simpledb_wal_oldest_pending_us`、`simpledb_wal_pending_transactions` 和 `simpledb_durable_lsn` 来定位这种停顿。

### 私有本地卷上的追加 WAL 模式（单机）

停写后把完整数据卷复制到独立的本地卷，仅挂载给一个单机 Primary。在节点 JSON 中设置 `{"storage":{"local_append_wal":true}}`，用 `simpledb primary --config node.json --storage file:///data` 启动。首次打开会转换该副本的 WAL 目录，要求独占本地卷。

每个同步批次追加一帧，包含原有 WAL 段、序号、任期、校验和及完成标记。活动日志的数据同步成功后，提交器才确认该批次。活动日志达到 2,048 帧或 8 MiB 时，下一次追加先把原文件封存，完成封存目录同步，再原子替换活动文件并同步卷目录。单个大事务可以完整跨过软上限。Linux 使用数据同步方式打开活动文件，通过向量写一次提交帧头、负载和完成标记；只有完整帧写入成功后才应答。其余平台对完整帧显式执行数据同步。正常写入时无需为每帧创建旧格式文件。回收整个封存文件时可直接删除，部分回收和离线导出会先转换为旧格式段。

重启校验封存文件和活动日志，重新建立每帧的位置索引。只有活动日志末尾未完成的帧可截除。完整帧损坏、封存文件截断或与另一份有效历史内容冲突会使恢复失败。停止 Primary 后可直接执行离线 PITR，或通过 `simpledb wal-export --storage file:///data` 将其导出为标准对象存储 WAL 文件。

`/v1/metrics` 导出可读 LSN、WAL 待处理笔数和字节、最老待写入年龄，以及合批排队、编码、持久化和可见性等待累计时间（`_us_total`，单位微秒）。

### 6.2 数据面端点

| 方法与路径 | 说明 |
|---|---|
| `POST /v1/query` | 执行单条参数化 SQL 或以分号分隔的多条 SQL，按顺序返回结果 |
| `POST /v1/query/batch` | 1-RTT 管线化批量查询：`{"queries": [{"sql": "...", "params": [...]}]}` |
| `POST /v1/query/stream` | 真流式 NDJSON 大结果集查询（首行为列元数据，后续每行为一行 JSON 数组） |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE /v1/dump/sessions/{id}` | 固定持久化快照的分批逻辑导出会话：复用 `pin_snapshot` 防 Compaction 回收，按主键/隐式 `_rowid` 游标分页并受批次内存预算约束（默认 64 MiB 查询配额下安全导出大表），会话结束后或空闲超时自动释放快照 |
| `POST / GET /v1/prepare` · `DELETE /v1/prepare/{stmt_id}` | 服务端 Prepared Statement 缓存注册、列出与释放 |
| `POST /v1/execute` | 按 `stmt_id` 与 `params` 执行已缓存的 Prepared Statement |
| `GET /v1/identity` | 查询 Multi-Raft 集群身份（`cluster_uuid`、`generation`） |
| `POST /v1/recovery/lookup` | 跨切主或跨代际按原身份、作用域、幂等键与请求摘要查证已提交结果（不推进当前会话水位） |
| `GET /v1/tx/status/{tx_id}` | 按事务回执 ID 查证提交状态与 `commit_lsn` |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | 获取 OIDC Discovery 公开配置（供 Studio UI PKCE 登录）与查询当前认证主体/RBAC 角色 |
| `POST /v1/tx/begin` | 开启交互式事务：`{"isolation": "repeatable_read", "read_only": false}` → 返回 `tx_id` |
| `POST /v1/tx/commit` | 提交交互式事务：`{"tx_id": "..."}`（支持 `Idempotency-Key`） |
| `POST /v1/tx/rollback` | 回滚交互式事务：`{"tx_id": "..."}` |
| `POST /v1/tx/batch` | 1-RTT 原子批事务：`{"statements": [{"sql": "...", "params": [...]}]}`（支持 `Idempotency-Key`） |
| `GET /v1/health` / `GET /v1/ready` | 节点健康检查与当前 `visible_lsn` / `writer_epoch`（被围栏降级时返回 `503`） |
| `GET /v1/metrics` | Prometheus 文本格式指标 |
| `GET /v1/openapi.json` / `GET /v1/docs` | OpenAPI 3.1 规范与交互式文档页面 |

#### 一次提交多条 SQL

在 Multi-Raft 分布式集群中，包含分区表操作的多语句脚本需单独提交，或使用 `/v1/tx/batch` 提交原子分布式 DML；单机非分区表可在同一个 `sql` 字符串中提交多条分号分隔的语句。下面的示例在空库中调用三次 `POST /v1/query`，依次建表并写入数据、替换索引、查询分页和总数。字符串、带引号的标识符和注释中的分号不会分隔语句。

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
- 首次报错立即停止，返回原错误码、SQLSTATE 和从 1 开始的 `error.statement_index`。自动提交时，先前成功的写入保留。用相同的 `Idempotency-Key` 和相同请求续跑未完成的脚本时，已有提交记录的写入不会重复执行，查询会重新读取数据。命中完整脚本回执时，直接返回原查询结果、各语句原始 LSN 和原顶层 LSN。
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
| `GET / PATCH /v1/admin/diagnostics/log-level` | 读取或调整当前进程的日志过滤规则。PATCH 示例为 `{"filter":"info,simpledb_server=debug"}` |
| `GET /v1/admin/diagnostics/statements?tenant=default&sort=total_ms&limit=50` | 按 SQL 摘要查看调用次数、错误数和延迟。省略 `tenant` 时包含所有租户 |
| `POST /v1/admin/diagnostics/statements/reset` | 清空本节点所有租户的 SQL 摘要统计，返回清除的条目数 `cleared` |
| `GET /v1/admin/diagnostics/queries?tenant=default` | 列出本节点正在执行的查询及其 `query_id`。省略 `tenant` 时包含所有租户 |
| `POST /v1/admin/diagnostics/queries/{query_id}/kill` | 请求协作式取消查询。请发往列出该查询的节点，`killed` 为 `false` 表示未找到活跃查询 |
| `GET /v1/admin/cluster/status` | 查看本节点状态，Multi-Raft 模式还返回缓存和 RPC 统计 |
| `GET /v1/admin/cluster/overview` | 查看各节点的可达性和集群目录摘要，单机模式返回本机状态 |
| `GET /v1/admin/diagnostics/locks` | 查看实时锁表快照 |
| `GET /v1/admin/diagnostics/deadlocks` | 查看最近死锁环路记录 |
| `GET /v1/admin/diagnostics/txns` | 查看当前活跃交互式事务列表 |
| `POST /v1/admin/diagnostics/txns/{tx_id}/kill` | 强制查杀指定阻塞事务并唤醒等待者 |
| `GET /v1/admin/diagnostics/audit` | 查询结构化安全与管控审计日志 |
| `GET /v1/admin/jobs/indexes` | 查看在线 `CREATE INDEX` 异步回填任务状态 |

在 Multi-Raft 模式下，管理请求需携带 `X-DB-Cluster-UUID` 和 `X-DB-Generation`。在 SQL 中，可用 `SHOW FULL PROCESSLIST` 或 `information_schema.processlist` 查看当前租户的活跃查询，用 `KILL QUERY <id>` 请求取消有权管理的查询，用 `information_schema.statement_stats` 查看当前租户的 SQL 摘要统计。自 v2.5.2 起，非租户级管理员（未获得 `*.*` 范围 `Admin` 权限的主体）在 `PROCESSLIST`、`KILL QUERY` 与 `SHOW STATUS` 中严格隔离至自身主体，在 `statement_stats` 中仅可见已授权数据库；慢查询日志与 `/v1/admin/diagnostics/slow-queries` 默认对 SQL 字面量归一化脱敏，避免泄露口令或敏感业务数据。

---

## 7. 命令行工具与备份恢复（CLI / PITR / Multi-Raft 灾备）

### 7.1 `simpledb-cli` 逻辑快照导出与幂等导入

`dump` 适用于单 Cell。Multi-Raft 集群使用[原生归档与灾备恢复](NATIVE_CLUSTER.md)，不支持 `dump --native`。

**中断续跑**时保留原文件、租户、目标库和 `--batch-size`。导入按 DDL 和数据批次提交，后续错误不会撤销先前已提交的批次。CLI 将本次写入和服务器重放的历史回执分开统计。回执只说明原请求已执行，不能证明当前数据仍在。删除表或重建同名库后，使用相同输入仍可能命中旧回执。独立恢复请指定新的空库，再核对表结构和数据。

JSONL 每行是一条 `meta`、`ddl` 或 `row` 记录。行记录的 `columns`、`column_types`、`values` 必须一一对应。非空二进制值使用偶数位十六进制字符串，空字节串写作 `""`，SQL 空值写作 `null`。格式错误时 CLI 报告行号并停止导入。

`simpledb-cli dump` 通过服务端固定快照会话（`/v1/dump/sessions`）执行无损逻辑导出，具有以下保障：

- **全局一致快照与防回收 Pin**：开始导出时自动选定已持久化的 `durable_lsn`（或校验显式 `--as-of-lsn` 未被 Compaction 回收，否则启动阶段立即报错），复用 `pin_snapshot` 保留快照直至导出完成、空闲超时（默认 60 秒，可通过 `SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS` 调整）或达到不可续期的会话最大生存期（默认 3600 秒，可通过 `SIMPLEDB_DUMP_SESSION_MAX_LIFETIME_SECS` 调整，防止长会话无限阻塞垃圾回收）。表结构、数据（含 `TEXT`/`BLOB`/离页 `JSON`）、自增号段上界、外键约束、视图与触发器全部从同一 LSN 读取，导出期间并发读写与 Compaction 不影响一致性。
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

### 7.2 离线时间点恢复（单机 PITR）

非破坏性恢复至全新目标存储路径，支持按精确 LSN 或 RFC 3339 时间戳恢复（纯对象存储 / 本地文件离线流式恢复）：

```bash
# 按时间戳恢复
./target/release/simpledb pitr \
  --source s3://my-bucket/node-1 \
  --target s3://my-bucket/node-1-restored \
  --to-time 2026-12-07T10:30:00Z

# 按 LSN 恢复
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-data \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1250
```

### 7.3 在线租户时间点克隆（`POST /v1/admin/pitr/clone`）

在运行中实例内直接将某租户在指定历史 `as_of_lsn` 的一致状态安全克隆为新租户（自动 Pin 快照防 GC 并返回新租户 API Key）：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/admin/pitr/clone \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{"source_tenant":"acme","target_tenant":"acme-staging","as_of_lsn":1200}'
```

### 7.4 Multi-Raft 集群 S3 校验、退役与重建

Multi-Raft 集群的灾备基线检查、历史水位推进与全簇重建均通过 `simpledb cluster` 子命令完成（详见 [NATIVE_CLUSTER.md](NATIVE_CLUSTER.md)）：

```bash
# 离线校验 S3 恢复基线完整性
./target/release/simpledb cluster verify-native-base --file cluster.json

# 检查归档对象链与历史水位（无需旧节点在线，直接传入源 S3 前缀）
./target/release/simpledb cluster inspect-archive --source s3://my-bucket/native-cluster

# 从已隔离的源 S3 归档独立重建全新一代 Multi-Raft 集群（零本地卷依赖）
./target/release/simpledb cluster restore-native \
  --source s3://my-bucket/native-cluster \
  --target new-cluster.json \
  --job-id "$(uuidgen)" \
  --isolation isolation.json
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
// 自动携带 X-DB-Min-LSN 保证因果读（Read-Your-Writes）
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

启动 `primary` 时可同时启用三路非阻塞审计导出与 OTLP 链路追踪：

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --storage s3://my-bucket/node-1 \
  --slow-query-ms 50 \
  --audit-storage s3://my-bucket/audit-logs \
  --audit-webhook https://siem.example.com/hook \
  --audit-webhook-secret my-hmac-secret \
  --otlp-logs-endpoint http://127.0.0.1:4318/v1/logs \
  --otlp-traces-endpoint http://127.0.0.1:4318/v1/traces
```

- Webhook 外送自动携带 `X-SimpleDB-Signature`（RFC 2104 HMAC-SHA256 签名）。
- 客户端携带 W3C `traceparent` 请求头时，服务端自动串联父子 Span 并在响应头回传 `X-DB-Trace-Id`。

### 9.2 Prometheus 监控指标

通过业务端口的 `GET /v1/metrics` 抓取指标，无需绑定集群代际。也可用 `--metrics-bind 127.0.0.1:9100` 开启独立 HTTP 端口，提供 `/metrics`、`/health` 和 `/ready`。设置 `SIMPLEDB_METRICS_AUTH_TOKEN` 或 `--metrics-auth-token` 后，两个端口的指标请求都需携带 `Authorization: Bearer <metrics-token>`。

- `simpledb_http_request_duration_seconds` 按路由统计 HTTP 延迟，`simpledb_sql_query_duration_seconds` 按读、写和 DDL 统计 SQL 延迟，均为直方图。
- `simpledb_tenant_queries_total` / `simpledb_tenant_writes_total` / `simpledb_tenant_rate_limited_total` / `simpledb_tenant_approx_storage_bytes` / `simpledb_tenant_memory_bytes_in_use`
- `simpledb_slow_queries_total` / `simpledb_deadlocks_total` / `simpledb_held_locks` / `simpledb_auth_failures_total`
- `simpledb_visible_lsn` / `simpledb_writer_epoch` / `simpledb_active_txns`
- `simpledb_block_cache_hits_l1_total` / `simpledb_block_cache_hits_l2_total` / `simpledb_block_cache_misses_total`
- `simpledb_audit_exported_total` / `simpledb_audit_dropped_total`

### 9.3 多云对象存储、QoS 治理与细粒度 RBAC / OIDC SSO

#### 1. 多云对象存储 URI（Apache OpenDAL 0.59）
除 `memory://`、`file:///path`、`s3://bucket/prefix` 外，SimpleDB 原生支持：
- **Google Cloud Storage**：`gs://my-bucket/node-1`（支持 `GOOGLE_APPLICATION_CREDENTIALS` / `GCS_ENDPOINT` / `?credential_path=...`）
- **Azure Blob Storage**：`azblob://my-container/node-1`（支持 `AZURE_STORAGE_ACCOUNT_NAME` / `AZURE_STORAGE_ACCOUNT_KEY` / `AZURE_STORAGE_SAS_TOKEN`）
- **阿里云 OSS**：`oss://my-bucket/node-1?endpoint=https://oss-cn-hangzhou.aliyuncs.com`（支持 `OSS_ACCESS_KEY_ID` / `OSS_ACCESS_KEY_SECRET`）
- **Cloudflare R2**：`r2://my-bucket/node-1?account_id=<id>`（支持 `CLOUDFLARE_ACCOUNT_ID` / `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY`）

#### 2. 多租户 QoS 与 Compaction I/O 限速
- **内存与超时配额**：创建/更新租户时可在 `quota` 中设置 `max_query_memory_bytes`（默认 64 MiB）、`max_tenant_memory_bytes`（默认 256 MiB）、`max_query_timeout_ms`（默认 30s），防止单条大查询拖垮集群。
- **后台 Compaction I/O 限速**：启动节点时传入 `--compaction-io-limit-bps 67108864`（或环境变量 `SIMPLEDB_COMPACTION_IO_LIMIT_BPS` / JSON 配置 `storage.compaction_io_limit_bytes_per_sec`），平滑限制后台合并带宽，保障在线 P99 延迟。

#### 3. 库/表级 RBAC 与 OIDC/JWT SSO
- 在节点配置 `simpledb.json` 中启用 `oidc`（支持 `HS256`、`RS256`、`ES256` 与自动 JWKS 缓存刷新）；自 v2.5.2 起，OIDC 强制要求配置 `audience` 或 `client_id` 且 JWT 携带非空 `sub`，发现文档强校验 `issuer` 匹配，外联客户端独立于集群 mTLS 且禁用 HTTP 重定向并拦截云元数据/内网 SSRF 地址；
- 通过 `POST /v1/admin/tenants/{slug}/roles` 定义库/表通配权限角色（如 `public_*` 只读、`app.*` DML、`app.*` DDL 独立分离），签发绑定 `rbac_roles` 的 API Key 或通过 OIDC JWT `roles` Claim 映射权限；在 Multi-Raft 集群中，密钥吊销、租户停用与 RBAC 降权跨节点即时生效（含已开启交互事务的 `/v1/tx/commit`）；
- 触发器在 `CREATE TRIGGER` 时即校验创建者对触发器体全部引用表的权限，触发执行时按 `调用者 ∩ 创建者`（`invoker ∩ definer`）权限交集运行，防止租户内存储型提权；显式 `X-SimpleDB-Tx-Id` 回执按认证主体隔离；
- HTTP 服务端默认采用同源 CORS（不再默认开放通配 `*`；如需跨域，可通过 `SIMPLEDB_CORS_ALLOWED_ORIGINS` 指定逗号分隔源列表或 `*`），并为 `/ui` 与 `/v1/docs` 返回 `Content-Security-Policy`、`X-Frame-Options: DENY` 和 `Referrer-Policy: no-referrer` 安全响应头；
- 打开 **SimpleDB Studio (`/ui`)** 连接弹窗，可切换 **OIDC SSO / JWT** 模式一键发起 PKCE S256 登录或粘贴 JWT，顶栏自动展示当前认证主体与角色。

### 9.4 内置性能压测工具

如需比较三节点部署下的导入、读写、转账和聚合性能，请参阅 [SimpleDB v2.5.1、OceanBase 与 TiDB 基准测试报告](BENCHMARK_V2.5.1.md)。报告使用统一的 Go 客户端，以下命令用于单独测试 SimpleDB。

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
| 写请求返回 `503 WriterFenced` / 健康检查 `503` | 当前节点已被安全围栏或所在 Raft 组暂未选出 Leader；使用 `simpledb cluster native-status` 检查各组任期、Leader 与 `fault` 字段，并通过 `GET /v1/tx/status/{tx_id}` 核对结果未知的提交。 |
| 开启 `--auth-enabled` 后请求报 `401` | 数据面需通过 `POST /v1/admin/tenants` 创建租户获取 API Key（`Authorization: Bearer <key>`），管理接口需传入与 `--admin-token` 一致的 Bearer Token。 |
| Multi-Raft 请求返回 `409 GENERATION_MISMATCH` | 集群已发生 S3 恢复或代际切换；重新调用 `GET /v1/identity` 获取新的 `cluster_uuid` 与 `generation` 后建立新连接。 |

### 9.6 在 Studio 中定位慢查询

在 [Studio 控制台](#11-simpledb-studio) 中选定租户和数据库，逐条运行下面的 SQL。第一条列出当前租户正在执行的查询，第二条按累计耗时列出当前节点上开销最大的十类 SQL。

```sql
SHOW FULL PROCESSLIST;

SELECT template_sql, calls, errors, total_ms, p95_ms, last_trace_id
FROM information_schema.statement_stats
ORDER BY total_ms DESC
LIMIT 10;
```

结合 `calls` 和 `p95_ms` 判断累计耗时来自高频调用还是单次慢查询。已启用追踪时，可用 `last_trace_id` 关联最近一次调用的链路。需要实时排查时，查看进程列表中的查询 ID 和状态。管理员可在列出该查询的节点上通过 `GET /v1/admin/diagnostics/queries` 核对详情。

如果运行过 Studio 的示例脚本，可以进一步检查 `events` 表的访问开销。**`EXPLAIN ANALYZE` 会实际执行查询**。输出中的 `scan_visible_rows`、`zonemap_blocks_skipped` 和 `peak_mem_bytes` 分别表示扫描的可见行数、跳过的数据块数和峰值内存字节数。

```sql
EXPLAIN ANALYZE SELECT * FROM events WHERE id >= 1;
```

---

## 10. Multi-Raft 分布式分区表、跨分片 2PC 事务与全局 SQL

SimpleDB 原生 Multi-Raft 集群（`simpledb server`）在每个融合节点内直接提供水平分区表、跨分片 Percolator 2PC / Async Commit 强一致事务与透明全局 SQL，客户端可连接集群中任意就绪节点的 SQL 端口。

### 10.1 启动 3 节点原生 Multi-Raft 集群

1. 校验集群清单并生成共享 peer 密钥：

```bash
./target/release/simpledb cluster validate-native --file deploy/native/cluster.example.json
head -c 32 /dev/urandom > /tmp/peer.key
```

2. 在 3 个独立持久卷上分别启动节点（`--bootstrap` 仅在首次建群时指定）：

```bash
for i in 1 2 3; do
  ./target/release/simpledb server \
    --file deploy/native/cluster.example.json \
    --node-id $i \
    --store /tmp/smdb-raft/node-$i \
    --peer-key /tmp/peer.key \
    --bootstrap &
done
```

3. 验证各组选举与 S3 首个恢复点就绪：

```bash
./target/release/simpledb cluster native-status \
  --file deploy/native/cluster.example.json \
  --node-id 1 \
  --peer-key /tmp/peer.key
```

更多关于 S3 `balanced`/`strict` 模式、mTLS、扩缩容、成员变更与灾备恢复的内容见 [NATIVE_CLUSTER.md](NATIVE_CLUSTER.md) 与 [NATIVE_OPERATIONS.md](NATIVE_OPERATIONS.md)。

### 10.2 分区表 DDL 与全局唯一索引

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
```

### 10.3 跨分片强原子 2PC / Async Commit 与透明全局 SQL

- **统一隔离级别语义**：单机与分布式路径统一支持 `ReadCommitted`、`RepeatableRead`（默认）与 `StrictSnapshot`，均保证读取自身写入、一致的锁定读行为与逐 Key 并发写冲突保护。
- **原子批量事务（`/v1/tx/batch`）**：单分片自动走 **1PC 快速路径**；跨分片自动走 **Percolator 2PC / Async Commit**，自动附带 `X-SimpleDB-Tx-Id` 原子回执并支持 `Idempotency-Key` 幂等重放与崩溃锁恢复。
- **交互式分布式事务（`POST /v1/tx/begin`）**：支持 `repeatable_read`、`strict_snapshot` 与 `read_committed`；非索引列主键点更新走零解码原地行补丁，跨分片 2PC 后台收敛自动合批。
- **分区同位 `LOCAL` 二级索引与透明全局 SQL**：非唯一 `LOCAL` B-Tree 二级索引与基表行同分片路由，消除批量写入与单分区 DML 的跨分片 2PC，Range 分区精确等值索引查询按分区顺序单分片短路；支持共置 Join、广播 Join、星型维度压缩字典广播下推（PAX 列直扫并命中 `copr_cache`）、批量 `IN (...)` 主键查、PK 正/倒序 `LIMIT` 直扫、分桶溢写 Hash Join（受查询内存配额与单查询 1 GiB 临时文件上限约束），以及两阶段分布式聚合与局部 Top-K 归并。
- **高吞吐批量写入**：批量 `INSERT` 经快速直写路径（`FastBatchWave` 多批合包与单锁 SST 范围存在性裁剪）在分片 Leader 原子校验唯一键，支持含 `STORED` JSON 生成列与同位二级 B-Tree / JSON 倒排索引的表（批量预热路径字典）。
- **历史版本与 S3 灾备**：历史 MVCC 水位通过 `simpledb cluster gc-native` 管理，全簇备份校验与恢复通过 `verify-native-base` / `inspect-archive` / `restore-native` 执行。

---

## 11. SimpleDB Studio

SimpleDB Studio 是内置的 Web 控制台（Console UI）。启动服务后，在浏览器打开 [http://127.0.0.1:8000/ui](http://127.0.0.1:8000/ui)。连接其他实例时，用该节点的 HTTP 或 HTTPS 地址加上 `/ui`，无需单独部署前端。

### 11.1 运行第一条查询

点击编辑器标签栏的 **+**，在空白标签页中粘贴下面的 SQL。将光标放在语句内，点击黄色的「运行」，下方结果表应显示一行，`total` 为 `5`。

```sql
SELECT 2 + 3 AS total;
```

首次打开时，编辑器里有一段示例脚本。**仅在测试库中使用「全部运行」体验这段脚本**。它会创建 `events` 表和索引，插入四行数据，再查询城市为 `Shanghai` 的记录。重复运行会追加数据。

### 11.2 配置连接与登录

1. 点击顶栏的连接名称，打开「连接设置」。服务地址留空会使用当前页面所在节点。初始租户和数据库均为 `default`，可在顶栏切换数据库。
2. 本地未开启认证时，API Key 可留空。启用认证后，填入 API Key，或选择「OIDC SSO / JWT」登录或粘贴 JWT。直接填写令牌时省略 `Bearer` 前缀。
3. 点击「测试连接」，再点击「保存」。测试通过 `/v1/health` 检查节点状态，不验证查表权限。如果节点已连接却看不到预期的表，先检查租户、数据库和当前身份的权限，再刷新「结构」。

凭证默认仅保存在当前浏览器标签页的会话中。勾选持久化后，凭证也会写入 `localStorage`。查询标签页中的 SQL 和参数、历史及自定义片段会保存在本地浏览器中，避免在共享设备上输入敏感内容。

### 11.3 浏览结构与复用 SQL

- 在「结构」中按表名、列名或索引名筛选，展开表查看列和索引。将鼠标移到表名上，可查看 DDL、插入标识符，或点击「预览前 100 行」在新标签页执行 `SELECT … LIMIT 100`。
- 在「历史」中按 SQL 搜索、收藏或载入记录。再次执行前，先确认顶栏的目标库和当前事务。
- 在「片段」中打开内置模板，或把常用 SQL 存为自定义片段。空库中的「加载示例脚本」会替换当前标签页的内容，请先保存草稿。

### 11.4 选择运行方式与绑定参数

| 操作 | 执行范围 |
| --- | --- |
| 运行 / 运行选区 | 优先执行选中的 SQL。没有选区时执行光标所在的语句。 |
| 全部运行 | 按顺序执行当前标签页的整段脚本。在自动提交模式下，后续语句出错不会撤销前面已提交的写入。 |
| 运行旁的下拉菜单 → 原子事务批量运行 | 把多条语句放在同一事务中提交，适合必须一起成功的写入。已有交互式事务或正在查看历史快照时不可用。 |
| 运行旁的下拉菜单 → 流式运行 (NDJSON) | 逐步显示选区或当前语句返回的结果。浏览器仍会保留已接收的行，查询大表时建议加 `LIMIT`。 |

要试用绑定参数，在新标签页中输入下面的 SQL，点击「参数」→「原始 JSON 数组」。将输入框里的 `[]` 整体替换为 `[2, 3]`，再点击「运行」。两个 `?` 按出现顺序取值，结果仍为 `5`。

```sql
SELECT ? + ? AS total;
```

也可以在表单中逐个指定参数类型和值。多语句批量运行和「执行计划」不会读取参数面板中的值。带参数的语句请逐条运行，查看执行计划时可换用具体的示例值。

### 11.5 查看结果、执行计划与导出

运行多条语句后，在结果区切换各条语句的结果。底栏显示连接状态、LSN 和查询耗时。「执行计划」可查看访问路径、命中索引及原始 EXPLAIN JSON。

- 点击列名依次切换升序、降序和原始顺序。筛选只作用于本次查询返回的行。排序时选中的单元格跟随原记录，筛选隐藏该记录时检查器关闭。
- 点击单元格查看详情。对示例表的 `payload` 列，可在 JSON 树中搜索键或值，将路径提取表达式插入编辑器。
- 「导出」使用**当前筛选和排序后的结果**，支持 CSV、JSON、JSONL 和 SQL INSERT，也可复制为 TSV 或 Markdown 表格。要导出本次查询的所有行，先清空筛选。预览中的 `LIMIT 100` 仍然有效。

### 11.6 事务、保存点与时间旅行

需要在提交前检查写入时，选择隔离级别和是否只读，点击「开启事务」。窄窗口下可从「事务设置」打开这些选项。**同一 Studio 页面内的查询标签页共享活动事务**。

1. 运行写入语句，再执行 `SELECT` 核对结果。可在下一次修改前新建保存点，之后用「回滚到此」撤销保存点以后的修改。
2. 确认无误后点击「提交」，要放弃整笔事务则点击「回滚」。普通表或索引的 DDL 会先提交已有写入，不能依靠后续回滚撤销这些写入。
3. 要对比历史数据，先结束事务，再打开顶栏「时间旅行」。输入仍在保留范围内的 LSN 并点击「应用」，或直接选择最近会话中的 LSN。看到只读快照提示后，重新执行查询。点击「退出时间旅行」并再次查询即可查看当前数据。

### 11.7 快捷键与常见问题

使用 `Ctrl+Enter` 运行当前语句或选区，`Ctrl+Shift+Enter` 运行全部，`Ctrl+E` 查看执行计划。macOS 将这三组快捷键中的 `Ctrl` 换为 `⌘`。用 `Shift+Alt+F` 格式化 SQL，按 `Esc` 关闭菜单或弹窗。右上角可查看快捷键、切换中英文和浅色或深色主题。拖动分隔条或聚焦后按方向键可调整面板大小。

- **点击「停止」或连接中断后，写入是否成功？** 停止等待响应不能证明写入已回滚。先核对业务数据，有事务回执 ID 时可用 `GET /v1/tx/status/{tx_id}` 查证，再决定是否重试。
- **出现「集群身份已变化」怎么办？** 先记下页面列出的待查证请求键，再点击「重新连接」并重新认证。请求键和事务回执 ID 用途不同，请勿将请求键直接填入事务状态接口。
