# SimpleDB 使用说明文档

**中文版** | [English](USER_GUIDE_EN.md)

> **SimpleDB** 是一款基于 Rust（Edition 2024）构建的云原生多租户 OLTP SQL 与 JSONB 数据库，零外部协调器（无 etcd），同一二进制支持**单机模式（`standalone` / `primary`）**与**原生 Multi-Raft 分布式集群模式（`server` / `cluster`）**。底层以对象存储（S3 / GCS / Azure / OSS / R2 / 本地文件系统 / 内存，经由 Apache OpenDAL）作为统一持久与灾备层，原生支持水平分区表（`HASH` / `KEY` / `RANGE` / `RANGE COLUMNS` / `LIST`）、跨分片 Percolator 2PC 与 Async Commit 强一致事务、分布式行锁、分区同位 `LOCAL` 二级索引、透明分布式 SQL、JSONB 倒排索引、时间点恢复（PITR）与多语言零依赖 SDK。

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
| **`simpledb-mysql-proxy` / `simpledb mysql-proxy`** | 独立无状态 MySQL 线协议 v10 代理（统一汇报 `8.4.4-SimpleDB-...`，支持 `mysql` CLI、`mysqldump --single-transaction` 及主流驱动、AST/Binder `COM_STMT_PREPARE` 完整列元数据与表/RBAC 校验、`COM_STMT_FETCH` 服务端游标、`COM_CHANGE_USER`、原子流式 `LOAD DATA LOCAL INFILE`（支持 `SET`/`@var`/`PARTITION`）、64 MiB `SDQ1` 二进制参数与 `SDB3`/`SDM2` 二进制响应、完整 `ColumnDefinition41`、`caching_sha2_password`/TLS/RSA-OAEP、Native Multi-Raft `/v1/identity` 代次绑定与 `--require-native`、`/health`/`/ready`/`/metrics` 管理端口）。 |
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

### 4.2 原生 Multi-Raft 分布式集群部署（1 / 3 / 5 票集群）

高可用与水平扩展统一由原生 Multi-Raft 集群提供（每组可按需配置 **1、3 或 5** 个持久化投票副本，默认 3 票，零外部 etcd 依赖）：

```bash
# 1. 生成或离线校验集群配置清单（--voters 支持 1 / 3 / 5，参考 deploy/native/cluster.example.json）
./target/release/simpledb cluster init-native --voters 3 --streams 3 --dr-root s3://my-bucket/native --output /etc/simpledb/cluster.json
./target/release/simpledb cluster validate-native --file /etc/simpledb/cluster.json --voters 3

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

- 支持 `CHECK` 约束（含 `NOT ENFORCED`）与外键 `RESTRICT` / `NO ACTION` / `CASCADE` / `SET NULL` 递归级联（支持会话级 `SET FOREIGN_KEY_CHECKS=0` 临时跳过外键检查，并在子表外键列上自动建立非唯一 B-Tree 索引；`ON DELETE/UPDATE SET DEFAULT` 与跨分片外键会被明确拒绝）。
- **字符集与排序规则（Collation）**：
  - 新建表的文本与枚举列默认采用 `utf8mb4_general_ci`（`PAD SPACE`，大小写与重音不敏感）；已有表保留元数据中存储的排序规则。
  - 支持基于 **CLDR 30.0.3 / MySQL 8.4** 的完整多级 **UCA 9.0.0** 排序引擎：`utf8mb4_0900_ai_ci`（重音+大小写不敏感、`NO PAD`，如 `'e' = 'é'`、`'ß' = 'ss'`、`'a' <> 'a '`）、`utf8mb4_0900_as_ci` / `utf8mb4_0900_as_cs` / `utf8mb4_0900_bin`（`NO PAD`）；
  - 支持 `utf8mb4_unicode_ci` / `utf8mb4_unicode_520_ci`（UCA 主权重重音+大小写不敏感、`PAD SPACE`）、`utf8mb4_bin`（大小写敏感、`PAD SPACE`）、独立 `utf8mb3` 排序规则（`utf8mb3_general_ci` / `utf8mb3_bin` / `utf8mb3_unicode_ci` / `utf8mb3_unicode_520_ci`）、`gbk_chinese_ci` / `gbk_bin`（中文排序，亦可用 `ORDER BY CONVERT(fileName USING gbk), id`）、官方权重表 `latin1_swedish_ci` / `latin1_general_ci` / `latin1_general_cs` / `latin1_bin`、`ascii_general_ci` / `ascii_bin` 与 `binary`。
  - 严格校验 `COLLATE` 与 `CHARACTER SET`：未知排序规则名报错 **errno `1273 (HY000)`**（不再静默回退），不兼容的显式排序规则混用报错 **errno `1267 (HY000)`**；表/列级 `DEFAULT CHARSET` 与 `COLLATE` 均校验兼容性。底层统一使用 UTF-8 编码存储。
- **扩展数据类型**：
  - `DECIMAL(p, s)` 支持精度最高 **65 位**、小数位最高 **30 位**（`DECIMAL(65, 30)`），裸 `DECIMAL` / `NUMERIC` / `DEC` / `FIXED` 按 MySQL 8.0/8.4 标准默认为 **`DECIMAL(10, 0)`**；通过 HTTP 传金额时可使用字符串或带类型十进制参数保留精度。
  - `TIME(fsp)` 采用有符号微秒数值内部存储（严格范围 `±838:59:59.000000`，支持 `'D HH:MM:SS[.fsp]'`、半入舍入与 `TIME_TRUNCATE_FRACTIONAL`）及数值保序索引编码；`TIMESTAMP(fsp)` 遵循会话 `time_zone` 做 UTC 转换（基于 `chrono-tz` 完整支持约 597 个 IANA 时区及历史夏令时、`Etc/GMT±N`、`UTC±H`/`GMT±H` 与宿主机 `SYSTEM`），而 `DATETIME(fsp)` 保持无时区墙钟语义；`DATE` 支持灵活格式（`YYYYMMDD`、`YYYY/MM/DD`）并校验 `1000-01-01..=9999-12-31`。
  - 支持 `MEDIUMINT [UNSIGNED]`（24 位范围边界）、`BINARY(N)`（`0x00` 右填充）、`VARBINARY(N)`、`FLOAT`/`DOUBLE`/`DECIMAL UNSIGNED`、`*ZEROFILL`、`TINY`/`MEDIUM`/`LONG` `TEXT`/`BLOB` 以及全范围无符号整数（`BIGINT UNSIGNED` 最大 `18446744073709551615`），并拒绝 `FLOAT`/`DOUBLE` 的 `NaN`/`Infinity`。
  - `ENUM('refused','completed')` 读回成员文本，索引与排序均按声明序号执行，严格模式拒绝未声明成员；`JSONB` 精确保留 `> i64::MAX` 的 `u64` 整数。

`ON UPDATE CURRENT_TIMESTAMP(6)`（含 `NOW()`/`LOCALTIME`/`LOCALTIMESTAMP`）在其他列的值实际变化时刷新时间，显式赋给时间列的值优先。`UTC_TIMESTAMP(6)` 提供微秒精度。`ALTER TABLE ... ADD/MODIFY/CHANGE COLUMN ... FIRST/AFTER` 同时调整旧行的列位置。批量插入时，`last_insert_id` 返回首个自动生成的 ID；向 `AUTO_INCREMENT` 列显式插入 `0` 时按 MySQL 规则自动生成下一个序列值（启用 `NO_AUTO_VALUE_ON_ZERO` 时写入字面 `0`）。

#### MySQL 字符集、索引升级和建表语句

HTTP SQL 引擎与 MySQL Proxy 对 `SET NAMES` 行为保持一致：均支持 `utf8mb4`、`utf8`、`utf8mb3`、`latin1`、`ascii`、`binary`、`gbk`（及 `DEFAULT`），可附带可选 `COLLATE <collation>`（严格校验排序规则是否存在 `errno 1273` 以及是否与字符集兼容），未知字符集返回 `errno 1115`。下面的三个连接变量也可用 `SHOW VARIABLES` 查询。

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

普通单机非分区表的 `CREATE INDEX` 默认三阶段并发回填（`WriteOnly` 双写 → 分批 `Shared` 锁回填 → `Ready` 生效），不阻塞常规读写。若希望异步提交索引回填任务，请求时携带 HTTP 头 `X-DB-Async-DDL: true`，并通过 `GET /v1/admin/jobs/indexes` 查询回填进度。Multi-Raft 分区表支持同步 `CREATE INDEX`（通过事务性 `Change::Rewrite` 回填分区同位 `LOCAL` 二级索引，不走单机异步回填路径）；遗留语法 `CREATE GLOBAL [UNIQUE] INDEX` 在原生 Multi-Raft 集群中未实现（执行将返回 `ERR 1235`）。

### 5.4 复杂查询（CTE、窗口函数、子查询、集合运算、视图、触发器与 `EXPLAIN`）

```sql
-- 递归 CTE
WITH RECURSIVE seq(n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM seq WHERE n < 5
)
SELECT * FROM seq;

-- 窗口函数（支持 ROW_NUMBER / RANK / DENSE_RANK / NTILE / LAG / LEAD / FIRST_VALUE / LAST_VALUE、时间 RANGE BETWEEN INTERVAL 帧及 STD*/VAR*/BIT_*/JSON_*AGG 窗口聚合）
SELECT id, dept_id, salary,
       RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS dept_rank,
       SUM(salary) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_sum
FROM employees;

-- LATERAL 派生表与 MySQL 8.0 JSON_TABLE（支持 FOR ORDINALITY、PATH、EXISTS PATH、NESTED PATH、ON EMPTY/ON ERROR）
SELECT jt.ord, jt.tag
FROM JSON_TABLE('["rust","oltp"]', '$[*]' COLUMNS (
  ord FOR ORDINALITY,
  tag VARCHAR(32) PATH '$'
)) AS jt;

-- 视图与触发器（触发器支持 IF / ELSEIF / ELSE / END IF 与 SIGNAL SQLSTATE）
CREATE OR REPLACE VIEW high_earners AS
  SELECT id, email, salary FROM employees WHERE salary >= 20000;

CREATE TRIGGER trg_audit_emp BEFORE INSERT ON employees
FOR EACH ROW
BEGIN
  IF NEW.salary <= 0 THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'salary must be positive';
  END IF;
  INSERT INTO audit_log (msg) VALUES (NEW.email);
END;

-- 标准 12 列 MySQL EXPLAIN（同时支持 EXPLAIN INSERT/UPDATE/DELETE 及 FORMAT=JSON / FORMAT=TREE）
EXPLAIN SELECT * FROM employees WHERE dept_id = 1;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1;
```

### 5.5 显式交互式事务、锁语义与嵌套 `SAVEPOINT`

交互式事务支持 `ReadCommitted`、`RepeatableRead`（默认）与 `StrictSnapshot` 三种隔离级别，超大事务自动 Spill-to-Disk 溢写临时文件，并支持命名 `SAVEPOINT`（自动提交模式下 `SAVEPOINT`/`RELEASE SAVEPOINT` 按 MySQL 语义视为空操作）：

- **明确拒绝 `SERIALIZABLE` 与 `STRICT-SNAPSHOT` 汇报**：`StrictSnapshot` 在 `@@transaction_isolation` / `SHOW VARIABLES` 中如实汇报并接受 **`STRICT-SNAPSHOT`**（不再伪装为 `SERIALIZABLE`）；执行 `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` 会明确返回 **`ERR 1235 (42000)`**，绝不静默降级为快照隔离（SI），避免误导应用产生写偏斜（Write Skew）。
- **分布式行锁与跨节点冲突基线**：单机与原生 Multi-Raft 集群统一支持 `SELECT ... FOR UPDATE`、`FOR SHARE`、`LOCK IN SHARE MODE`、`NOWAIT` 与 `SKIP LOCKED`（在 Multi-Raft 中由键所属 **Data Raft 组 Leader** 经 `cluster.net` 内部 HMAC + 防重放 + 证书钉扎 mTLS 通道协调，不暴露于对外 SQL 端口；授权路径强制 `LeaderAuthority` 多数派 `read_index` 与租约围栏、单调 `lock_seq` 防乱序、RAII 释放守护、远端优先加锁、60 秒默认租约（封顶 300 秒）与后台 `ttl / 3` 自动续租，失租立即围栏中止事务，并支持会话级 `SET innodb_lock_wait_timeout`，默认 5 秒）。跨节点提交 `Plan` 携带逐键冲突基线，保证 `READ COMMITTED` 与 `REPEATABLE READ + FOR UPDATE` 均按正确基线校验，不因并发写其他版本误报 `1020`。
- **`REPEATABLE READ` 与 InnoDB 当前读语义差异**：在 `REPEATABLE READ` 下，普通非锁定 `SELECT` 读取事务起始快照，显式锁定读读取最新已提交版本；若未先加行锁就对同一行发起并发 `UPDATE`/`DELETE`，SimpleDB 按 MVCC 首次提交者胜出返回 **`ERR 1020 (40001)`**（不同于 InnoDB 的隐式当前读与间隙锁）。对热点并发写建议先执行 `SELECT ... FOR UPDATE` 或使用 `READ COMMITTED`，并在应用重试逻辑中同时处理 `1020`、`1213` 与 `1205`。
- **死锁全事务回滚（InnoDB 语义）**：当交互式事务中途发生死锁（`ERR 1213`）时，SQL 引擎与 MySQL Proxy 均会**立即回滚并终止整个事务**（清除 `SERVER_STATUS_IN_TRANS`），确保死锁之前的未提交写入不会被意外提交。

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

临时表支持原子 `ALTER TABLE` 以及 `CREATE INDEX`、`DROP INDEX` 与 `RENAME INDEX`（校验现有行的唯一性并在出错时整体回滚）；不支持在临时表上创建触发器和显式 `ANALYZE TABLE`（这些操作返回 1235，保留同名持久表）。单独的 `RENAME TABLE` 按 MySQL 语义操作持久表。若 `/v1/tx/batch` 在清空临时表后失败，会恢复清空前的行和自增序列。批次内在首次清空前已成功分配的 ID 仍然消耗。

跨 HTTP 请求持有命名锁时，先调用 `POST /v1/sessions`，再把返回的 UUID 放入每次 SQL 请求的 `X-DB-Session-ID` 请求头（经由 MySQL Proxy 时自动绑定当前连接会话）。`GET_LOCK(name, timeout)` 支持 `timeout = 0`（非阻塞尝试）、`timeout > 0`（异步阻塞等待直至获取或超时）以及负超时（封顶 300 秒），并配套提供 `IS_FREE_LOCK(name)`、`IS_USED_LOCK(name)`、`RELEASE_LOCK(name)` 与 `RELEASE_ALL_LOCKS()`。同会话可重入获取，重复获取需要对应次数的 `RELEASE_LOCK`。提交或回滚事务都保留锁，调用 `DELETE /v1/sessions/{id}` 或断开 MySQL 连接可释放该会话的全部锁。命名锁目前为当前服务节点会话内状态，会话空闲一小时后过期，主节点切换后需重新建立。会话默认启用严格模式，显式执行 `SET SESSION sql_mode=''` 后，非法枚举值写作错误成员（读回空字符串）。

#### MySQL 备份恢复、清表和监控

从 v1.9.1 起，恢复带表锁的 SQL 备份前，请将服务端和 `simpledb-cli` 一起升级到 v1.9.1 或更高版本。

`SELECT VERSION()`（无论是否带 `FROM` 表或 `FROM DUAL`）、`SHOW VARIABLES LIKE 'version'` 以及 HTTP `/v1/query` 在 MySQL Proxy 与 SQL 引擎两端均已统一返回 `8.4.4-SimpleDB-<version>` 版本串。

`TRUNCATE [TABLE] logs` 清空单表，保留列、约束、索引和触发器，不触发逐行 DELETE 事件。空表也可以清空，下一次自动分配的 ID 从 1 开始。需要 DDL 权限。当 `FOREIGN_KEY_CHECKS=1` 且其他表通过外键引用该表时会拒绝清空。交互事务沿用上述 DDL 隐式提交规则，原子批次内的清表可随整批回滚。清理按页扫描并在一个事务中删除旧数据，大表应预留执行时间和事务空间。

已有 SQL 备份可用新版 CLI 原样导入空的目标库，或直接经由 `simpledb-mysql-proxy` 使用 `mysqldump --single-transaction` 导出与 `mysql` 导入。在无持锁状态下执行 `UNLOCK TABLES` 为空操作，不会误提交活动快照事务（保障 `mysqldump --single-transaction` 的 `SAVEPOINT` 正常生效）。示例文件 `backup.sql` 包含以下内容。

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

`SHOW TABLE STATUS [LIKE 'logs' | WHERE ...]` 返回标准 MySQL 8.0/8.4 18 列结构，分页扫描当前可见的键值对（包括事务自己的写入）。大小为逻辑编码字节数，不含历史版本、WAL、压缩和文件开销。大库可使用 `LIKE` 或 `WHERE` 缩小范围。单表行数超出 `max_scan_rows` 时以下四项均返回 SQL NULL，执行超时或存储异常会报错。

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

-- 4. 在线 ALTER TABLE（支持 ALGORITHM/LOCK/CONVERT TO CHARSET/INVISIBLE INDEX/AUTO_INCREMENT 调高或调低至 MAX+1）与 RENAME TABLE
ALTER TABLE employees MODIFY COLUMN email VARCHAR(255) NOT NULL;
ALTER TABLE employees CHANGE COLUMN salary base_salary BIGINT NOT NULL DEFAULT 0;
ALTER TABLE employees AUTO_INCREMENT = 1001;
ALTER TABLE employees ALTER INDEX idx_dept INVISIBLE;
ALTER TABLE employees RENAME INDEX idx_dept TO idx_dept_v2;
ALTER TABLE employees RENAME TO staff;

-- 5. INFORMATION_SCHEMA、SHOW 视图与会话级 SQL Prepared Statement（支持 @user_var）
SELECT TABLE_NAME, TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'default';
SHOW INDEX FROM staff;
SHOW TABLE STATUS LIKE 'st%';
SHOW FULL COLUMNS FROM staff;
DESCRIBE staff;

SET @target_id = 99;
PREPARE find_staff FROM 'SELECT id, email FROM staff WHERE id = ?';
EXECUTE find_staff USING @target_id;
DEALLOCATE PREPARE find_staff;

-- 6. 语句级超时 Hint（也可使用 X-DB-Timeout-Ms 请求头或 timeout_ms 字段）与索引提示
SELECT /*+ MAX_EXECUTION_TIME(2000) */ COUNT(*) FROM staff USE INDEX (idx_dept_v2);
```

### 5.7 MySQL 8.0 / 8.4 兼容矩阵

SimpleDB 统一对外汇报 `8.4.4-SimpleDB-<version>`，在 SQL 方言、元数据与 MySQL v10 线协议代理三层提供以下核心兼容能力：

#### 1. SQL 方言、表达式求值与 DDL 兼容
- **MySQL 8.0/8.4 隐式转换与求值语义**：字符串与数值比较自动按数值语义求值（`'123' = 123` 为 `1`、`'0' < 100` 为 `1`）；字符串布尔语义与 MySQL 一致；`||` 默认作为逻辑 `OR`（启用 `PIPES_AS_CONCAT` 或 `ANSI` `sql_mode` 时为字符串拼接）；`1 / 0`、`1 % 0`、`1 DIV 0` 默认返回 `NULL`（启用 `ERROR_FOR_DIVISION_BY_ZERO` 叠加严格模式时按 MySQL 语义报错/告警）且整数除法遵循会话 `div_precision_increment`（默认 4）返回精确 `DECIMAL`；`UPDATE` 与 `INSERT ... ON DUPLICATE KEY UPDATE`（含 `AS new(...)` 行别名与逗号多表 `UPDATE`）严格按 MySQL **从左到右**顺序求值；未支持选项或安全空操作诚实发出 `Note(1235)` 告警并支持 `lock_wait_timeout`。
- **类型转换、默认值与虚拟表**：完整支持 `CONVERT(expr, type)` 与 `CONVERT(expr USING charset)`、`CAST(str AS CHAR(N))` 截断、DML 中的 `DEFAULT` 与 `DEFAULT(col)`（`VALUES(DEFAULT)`、`SET col = DEFAULT`、`INSERT INTO t () VALUES ()`）、以及虚拟 `DUAL` 表（`SELECT ... FROM DUAL`）。
- **扩展 DDL**：`ALTER TABLE` 支持 `ALGORITHM=`、`LOCK=`、表选项（`ENGINE`/`COMMENT`/`CHARSET`/`COLLATE`）、`CONVERT TO CHARACTER SET`、`ALTER INDEX ... VISIBLE|INVISIBLE`、`DISABLE/ENABLE KEYS`、`ADD/DROP/TRUNCATE PARTITION`，以及临时表上的原子 `ALTER TABLE` 与索引 DDL。支持 `PARTITION BY LIST [COLUMNS]`、多列 `RANGE COLUMNS`、`RANGE (YEAR()/TO_DAYS()/UNIX_TIMESTAMP())`（单表统一上限 `MAX_PARTITIONS = 8192`）与分区表 `AUTO_INCREMENT`。
- **扩展查询与内置函数**：支持 `LATERAL` 派生表、`JSON_TABLE`、`JOIN ... USING`、行构造标量子查询、`USE`/`FORCE`/`IGNORE INDEX`、`ONLY_FULL_GROUP_BY`（含 `ANY_VALUE()`）、时间 `RANGE BETWEEN INTERVAL` 窗口帧、触发器 `IF`/`ELSEIF`/`ELSE` 与标准 MySQL `SIGNAL SQLSTATE`（在 `SHOW CREATE TRIGGER`、`SHOW TRIGGERS`、`INFORMATION_SCHEMA.TRIGGERS` 与 `mysqldump` 中均以干净的 `SIGNAL SQLSTATE` 语法存储与渲染），以及完整 MySQL 8.0/8.4 常用内置函数：`TIMESTAMPADD`、`CONVERT_TZ`、`TO_DAYS`/`FROM_DAYS`/`TO_SECONDS`、`ADDTIME`/`SUBTIME`/`TIMEDIFF`、`YEARWEEK`/`WEEKOFYEAR`/`DAYNAME`/`MONTHNAME`/`MAKEDATE`/`MAKETIME`/`TIME_FORMAT`、`IS_UUID`/`UUID_TO_BIN`/`BIN_TO_UUID`、`AES_ENCRYPT`/`AES_DECRYPT`/`RANDOM_BYTES`、`BIT_AND`/`BIT_OR`/`BIT_XOR`、`JSON_ARRAY_INSERT`/`JSON_STORAGE_SIZE`、`FORMAT`/`MID`/`INSERT`/`OCTET_LENGTH`/`BIT_LENGTH`/`BIN`/`OCT`/`CONV`/`COT`/`BIT_COUNT`、`INET_ATON`/`INET_NTOA`/`INET6_ATON`/`INET6_NTOA`/`IS_IPV4`/`IS_IPV6`/`IS_IPV4_COMPAT`/`IS_IPV4_MAPPED`、`CHARSET`/`COLLATION`/`COERCIBILITY`、`USER`/`CURRENT_USER`/`CONNECTION_ID`/`ROW_COUNT`、`GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK`/`RELEASE_ALL_LOCKS` 等。

#### 2. `INFORMATION_SCHEMA` 与 `SHOW` 精确元数据
- **24 张标准 MySQL 8.0/8.4 `INFORMATION_SCHEMA` 表（另加 SimpleDB 扩展表 `STATEMENT_STATS`，共 25 张）**：
  - 19 张实时表：`TABLES`（21 列）、`COLUMNS`（22 列）、`STATISTICS`（18 列）、`TABLE_CONSTRAINTS`（7 列）、`KEY_COLUMN_USAGE`（12 列）、`REFERENTIAL_CONSTRAINTS`（11 列）、`SCHEMATA`（6 列，含 `information_schema`）、`VIEWS`（10 列）、`TRIGGERS`（22 列）、`ENGINES`（6 列）、`CHECK_CONSTRAINTS`（4 列）、`PROCESSLIST`（8 列）、`PARTITIONS`（25 列）、`CHARACTER_SETS`（4 列）、`COLLATIONS`（7 列）、`COLLATION_CHARACTER_SET_APPLICABILITY`（2 列）、`USER_PRIVILEGES`（4 列）、`SCHEMA_PRIVILEGES`（5 列）、`TABLE_PRIVILEGES`（6 列）；
  - 5 张标准 0 行兼容结构表（确保驱动、GUI 与 `mysqldump` 探查不报 `1146`）：`ROUTINES`、`PARAMETERS`、`EVENTS`、`FILES`、`COLUMN_STATISTICS`；
  - 另提供 SimpleDB SQL 摘要监控表 `INFORMATION_SCHEMA.STATEMENT_STATS`。
- **标准 MySQL 8.0/8.4 `SHOW` 结构**：`SHOW FULL COLUMNS`（9 列）、`SHOW INDEX`（15 列，支持 `WHERE`）、`SHOW TABLE STATUS`（18 列，支持 `LIKE`/`WHERE`）、`SHOW COLLATION`（7 列，含 MySQL 标准 `Id` 与 `Pad_attribute`）、`SHOW CHARACTER SET` / `SHOW CHARSET`（4 列）、`SHOW CREATE VIEW`（4 列）、`SHOW TRIGGERS`（11 列，支持 `WHERE`）、`SHOW CREATE TRIGGER`（7 列）、`SHOW PROCESSLIST`（8 列）、`SHOW DATABASES`（含 `information_schema`）、`SHOW GRANTS`、`SHOW WARNINGS` / `SHOW ERRORS` / `SHOW COUNT(*) WARNINGS|ERRORS`、`SHOW PROCEDURE|FUNCTION STATUS`（11 列，0 行）、`SHOW EVENTS`（15 列，0 行）、`SHOW VARIABLES` 与 `SHOW STATUS`。

#### 3. MySQL 线协议 v10 Proxy 能力（`simpledb-mysql-proxy`）
- **预处理语句与元数据**：`COM_STMT_PREPARE` 调用上游由真实 AST + Schema Binder 驱动的 `/v1/prepare` 描述接口，在准备阶段完成表/列校验（缺表即报 `1146`）、`BindBudget` 列/视图展开限额与 RBAC 鉴权，并返回真实列数、丰富 `ColumnDefinition41` 元数据（含 `table`、`org_table`、`org_name`、`NOT_NULL`/`PRI_KEY`/`AUTO_INCREMENT`/`ENUM`/`BINARY` 标志位及排序规则 ID）以及 AST 推导的 `route_template`（配合 `/v1/topology/routes` 多类型/复合分区键路由提示，使预处理语句同样直达目标分区 Raft Leader）；支持 `COM_STMT_FETCH` 服务端只读游标（桥接 `/v1/query/stream`，默认限制每连接 16 个游标、每连接 64 MiB / 全局 256 MiB 缓冲配额与独立 120 秒空闲超时 `cursor_idle_timeout_secs`）与 `COM_CHANGE_USER`。
- **大数据与导入导出**：支持流式 `LOAD DATA LOCAL INFILE` 导入（`autocommit=1` 下将多分块写入封装为单个原子事务以便出错整体回滚，按批增量解析并受 `net_read_timeout` 与 `transaction_read_only` 约束，支持 `SET` 赋值、`@user_var` 列目标与 `PARTITION (...)` 子句）；通过 `SDQ1` 紧凑二进制协议上传参数消除 2 倍十六进制膨胀（限制参数数 `<= 65,536` 与 `CELL_WIDE_DECIMAL <= 512` 字节 / 65 位），配合 `SDB3`/`SDM2` 二进制响应帧干净支持 64 MiB 二进制 BLOB 参数（超限规范返回 `1153/08S01`）；完整支持 `mysqldump --single-transaction`（配合 Native `/v1/dump/sessions` 支持分区表快照导出，且触发器渲染为干净的 `SIGNAL SQLSTATE`）。
- **会话行为与安全语义**：遵循握手 `CLIENT_FOUND_ROWS` 区分匹配行数与变更行数；全链路对齐 `NO_BACKSLASH_ESCAPES` 词法与多语句切分，强制 `COM_PROCESS_KILL` / `KILL` RBAC 与跨租户隔离；端到端透传 `SET FOREIGN_KEY_CHECKS=0`、`SET time_zone`（基于 `chrono-tz` 完整支持约 597 个 IANA 时区及历史 DST、`Etc/GMT±N`、`UTC±H`/`GMT±H` 与 `SYSTEM`，非法时区报 errno `1298`，`TIMESTAMP` 按时区换算而 `DATETIME` 保持无时区）、`SET innodb_lock_wait_timeout`、`SET group_concat_max_len` 与上游求值的 `@user_var`（单会话限 256 个变量与 `8 MiB` 字节配额并计入 `TenantMemRegistry`）；接受 `SET unique_checks=0|1`（作为安全兼容空操作并产生 `Note` 告警，LSM 唯一约束始终保持强校验以保障数据一致性并支持无修改 `mysqldump` 恢复）、`SET information_schema_stats_expiry` 与 `LOCK TABLES ... READ LOCAL`；拒绝 `SET GLOBAL`（`1227`）与未知系统变量（`1193`）；透传真实 `warning_count` 与 `SHOW WARNINGS`；语法错误的 DDL 不会在解析前误提交未决 DML。

### 5.8 云原生边界与明确不支持的特性（Cloud-Native Non-Goals）

为保持云原生多租户 Multi-Raft + 对象存储 LSM + OIDC/RBAC 架构的简洁性、高吞吐与安全隔离，SimpleDB **刻意不支持**以下传统单机 MySQL 机制，并提供对应的云原生替代方案：

| 明确不支持的特性 | 架构原因 / 行为 | SimpleDB 云原生替代方案 |
|---|---|---|
| **MySQL 物理 Binlog 复制协议**（`COM_BINLOG_DUMP*`、GTID 复制、`SHOW MASTER/REPLICA STATUS`） | 单一全局物理 Binlog 与多组 Multi-Raft + S3 LSM 架构冲突 | 高可用由 **Native Multi-Raft** 保障；灾备由 **S3 `balanced`/`strict` 归档与 `restore-native`** 承担 |
| **InnoDB Gap Lock / Next-Key Lock** | 分布式范围间隙锁严重损害 Multi-Raft + LSM 写吞吐与扩展性 | MVCC 快照读 + Data-group Raft Leader 协调的点行锁（`FOR UPDATE`/`FOR SHARE`/`NOWAIT`/`SKIP LOCKED`） |
| **`SERIALIZABLE` 隔离级别** | 明确返回 **`ERR 1235`** 拒绝，不静默回退为 SI（防止写偏斜误判） | 使用 `REPEATABLE READ`（默认）、`READ COMMITTED` 或 `StrictSnapshot` |
| **存储过程、存储函数与事件调度**（`CREATE PROCEDURE`/`FUNCTION`/`EVENT`、`CALL`） | 有状态过程式 VM 与云原生无状态计算及多租户隔离边界冲突（对应 `I_S`/`SHOW` 返回 0 行兼容结构） | 应用层编排 / Kubernetes CronJob + 触发器（支持 `IF`/`ELSEIF`/`ELSE` 与 `SIGNAL`）与内置函数 |
| **服务端本地文件访问与 DoS 函数**（非 `LOCAL` 的 `LOAD DATA INFILE`、`INTO OUTFILE`、`LOAD_FILE()`、`BENCHMARK()`） | 多租户云数据库的严重越权读写与 CPU DoS 风险 | 客户端 **`LOAD DATA LOCAL INFILE`**、对象存储（OpenDAL）或 `simpledb-cli dump/load` |
| **`XA` 外部分布式事务与 `FLUSH TABLES WITH READ LOCK`（FTWRL）** | 长持有跨系统 2PC 锁与全局写冻结破坏 Multi-Raft 租约与多租户 SLA | 内置跨分片 **Percolator 2PC / Async Commit**、应用层 Outbox/Saga、MVCC 一致性快照与 `/v1/dump/sessions` |
| **可写 `mysql.*` 系统表与 `'user'@'host'` 主机 ACL** | 传统单机静态授权模型与多租户零信任管控不匹配 | 多租户 **REST API Key + 库/表级 RBAC + OIDC/JWT SSO**（SQL 侧提供只读 `SHOW GRANTS` 与 `I_S.*_PRIVILEGES`） |
| **完整 `performance_schema` 与 `sys` 库** | 重型 InnoDB 内部观测表 | **Prometheus `/v1/metrics`**、**OpenTelemetry Tracing**、`/v1/admin/diagnostics/*` 与 `INFORMATION_SCHEMA.STATEMENT_STATS` |
| **空间类型（`SPATIAL`/`GEOMETRY`）、复合子分区（`SUBPARTITION`）、跨分片外键、零日期（`0000-00-00`）与非 UTF-8 磁盘编码** | 维护与分布式一致代价极高或已被 MySQL 8.4 严格模式弃用 | `HASH`/`KEY`/`RANGE`/`RANGE COLUMNS`/`LIST` 单层分区、非分区表外键、标准 `DATE`（`1000-01-01..=9999-12-31`）与统一 UTF-8 存储 |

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
| `Accept: application/vnd.simpledb.bin-v3` / `application/vnd.simpledb.multi-v2` | 请求 | 可选的紧凑二进制响应协商头：`SDB3`（`bin-v3`）用于 `/v1/query` 与 `/v1/execute` 单条成功结果，`SDM2`（`multi-v2`）用于多语句 `/v1/query` 与 `/v1/tx/batch` 结果，均在响应体中无损承载 `rows_changed`、任意大小 `warnings` 与 `tx_committed_implicitly`（兼容旧版 `application/x-simpledb-bin`；错误响应回退 JSON，`simpledb-mysql-proxy` 默认启用）。 |
| `X-SimpleDB-Error-Kind` | 响应 | 机器可读的结构化错误分类标签（同步写入 JSON `error.kind` 字段，如 `payload_too_large`、`deadlock`、`write_conflict`、`generation_mismatch`）。 |
| `X-DB-No-Receipt` | 请求 | 设为 `1` 且未指定 `X-Client-Tx-Id` / `Idempotency-Key` 时，跳过合成事务回执写入以降低非幂等写入放大（Native 集群下 `simpledb-mysql-proxy` 默认启用；需要 `/v1/tx/status/{tx_id}` 查证时请勿设置）。 |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | 响应 | 当前响应对应的 LSN、节点角色与耗时（ms）。 |

请求体大小上限由 `ServerOptions.max_query_body_bytes`（默认 `72 MiB`，统一覆盖 `/v1/query`、`/v1/query/batch`、`/v1/query/stream`、`/v1/prepare`、`/v1/execute` 与 `/v1/tx/batch`）与 `ServerOptions.max_compressed_body_bytes`（默认 `16 MiB`）配置，`POST /v1/sessions` 上限为 `4 KiB`，超限统一返回 HTTP `413`（`errno 1153`、`error.kind = "payload_too_large"`）。租户并发配额、`ReadOnly` 写拦截与入站请求体内存预算（`IngressMemGuard`）均在解压与缓冲请求体之前/期间生效。代理透传头 `x-db-client-host`（合法主机字符集且 `<= 255` 字节）与 `x-db-conn-id` 仅对受信任调用方（mTLS 客户端证书、签名内部路由、回环地址、租户管理员或环境变量 `SIMPLEDB_TRUSTED_PROXY_IPS` 白名单）生效。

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
| `POST / GET /v1/prepare` · `DELETE /v1/prepare/{stmt_id}` | 由 AST + Schema Binder 驱动的服务端 Prepared Statement 注册（准备阶段校验表/列与 RBAC 权限，并返回可选 AST `route_template`）、列出与释放 |
| `POST /v1/execute` | 按 `stmt_id` 与 `params` 执行已缓存的 Prepared Statement |
| `GET /v1/topology/routes` | 返回经 RBAC 过滤的 Multi-Raft 多类型/复合分区键 Leader 路由提示（供 SDK 与 `simpledb-mysql-proxy` 直连路由） |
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
| `GET / PATCH / DELETE /v1/admin/tenants/{slug}` | 查询 / 更新状态与配额 / 安全删除租户（单机与原生 Multi-Raft 均支持；禁止删除内置 `default` 租户，Multi-Raft 下执行全簇 `FenceTenant` 围栏、原子清理 Meta 目录与 `security_epoch`、全组复制 `Action::DropTenant` 并在 Compaction 回收跨分片空间） |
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

`simpledb-cli dump` 面向单机端点（不支持 `dump --native`）；原生 Multi-Raft 节点现已开放 `/v1/dump/sessions` 逻辑快照会话接口（支持导出分区表并完整保留 `PARTITION BY` DDL），同时可通过 `simpledb-mysql-proxy` 执行 `mysqldump --single-transaction`。Multi-Raft 全簇灾备与换代重建仍使用[原生 S3 归档与灾备恢复](NATIVE_CLUSTER.md)。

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

通过业务端口的 `GET /v1/metrics` 抓取指标，无需绑定集群代际。也可用 `--metrics-bind 127.0.0.1:9100` 开启独立 HTTP 端口，提供 `/metrics`、`/health` 和 `/ready`。设置 `SIMPLEDB_METRICS_AUTH_TOKEN` 或 `--metrics-auth-token` 后，两个端口的指标请求都需携带 `Authorization: Bearer <metrics-token>`；当启用认证（`auth_enabled`）或 OIDC 且未单独配置 `metrics_auth_token` 时，`/v1/metrics` 默认 fail-closed，要求携带 `admin_token` 或具备管理员角色的 OIDC JWT。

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
- 通过 `POST /v1/admin/tenants/{slug}/roles` 定义库/表通配权限角色（如 `public_*` 只读、`app.*` DML、`app.*` DDL 独立分离），签发绑定 `rbac_roles` 的 API Key 或通过 OIDC JWT `roles` Claim 映射权限；在 Multi-Raft 集群中，密钥吊销、自定义 OIDC 角色删除（fail-closed，无默认放行回退）、租户停用与 RBAC 降权跨节点即时生效（含已开启交互事务的 `/v1/tx/commit`）；`INFORMATION_SCHEMA.STATEMENT_STATS` 仅限租户管理员查询，`SHOW STATUS` 与 `KILL`/`KILL QUERY` 严格按租户隔离；
- 触发器在 `CREATE TRIGGER` 时即校验创建者对触发器体全部引用表（含 ODKU、`REPLACE`、多表写与 `IF`/`ELSEIF` 条件）的权限，触发执行时按 `调用者 ∩ 创建者`（`invoker ∩ definer`）权限交集运行，防止租户内存储型提权；显式 `X-SimpleDB-Tx-Id` 回执按认证主体隔离；代理身份头 `x-db-client-host` / `x-db-conn-id` 仅在受信调用方（mTLS、签名路由、回环、租户管理员或 `SIMPLEDB_TRUSTED_PROXY_IPS`）生效；
- HTTP 服务端默认采用同源 CORS（不再默认开放通配 `*`；如需跨域，可通过 `SIMPLEDB_CORS_ALLOWED_ORIGINS` 指定逗号分隔源列表或 `*`），并为 `/ui` 与 `/v1/docs` 返回 `Content-Security-Policy`、`X-Frame-Options: DENY` 和 `Referrer-Policy: no-referrer` 安全响应头；
- 打开 **SimpleDB Studio (`/ui`)** 连接弹窗，可切换 **OIDC SSO / JWT** 模式一键发起 PKCE S256 登录或粘贴 JWT，顶栏自动展示当前认证主体与角色。

### 9.4 内置性能压测工具

如需比较三节点部署下的导入、读写、转账和聚合性能，请参阅 [SimpleDB v2.5.3、OceanBase 与 TiDB 基准测试报告](BENCHMARK_V2.5.3.md)。报告使用统一的 Go 客户端，以下命令用于单独测试 SimpleDB。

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

### 10.2 分区表 DDL、分区管理与分布式执行计划

```sql
-- 1. HASH / KEY / RANGE / 多列 RANGE COLUMNS / LIST 分区建表（支持分区表 AUTO_INCREMENT 与 PARTITION GROUP 共置）
CREATE TABLE accounts (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  email VARCHAR(128) NOT NULL,
  balance BIGINT NOT NULL
) PARTITION BY HASH(id) PARTITIONS 12;

CREATE TABLE orders (
  id BIGINT NOT NULL,
  region VARCHAR(32) NOT NULL,
  order_date DATE NOT NULL,
  amount DECIMAL(18, 2) NOT NULL,
  PRIMARY KEY (id, order_date)
) PARTITION BY RANGE(YEAR(order_date)) (
  PARTITION p2025 VALUES LESS THAN (2026),
  PARTITION p2026 VALUES LESS THAN (2027)
);

CREATE TABLE regional_events (
  region VARCHAR(16) NOT NULL,
  id BIGINT NOT NULL,
  payload JSON,
  PRIMARY KEY (region, id)
) PARTITION BY LIST COLUMNS(region) (
  PARTITION p_east VALUES IN ('cn-east', 'ap-east'),
  PARTITION p_west VALUES IN ('us-west', 'eu-west')
);

-- 2. 创建分区同位 LOCAL 二级索引，与基表行同分片路由（支持并发流量下的安全 DDL）
CREATE INDEX idx_orders_region ON orders (region);

-- 3. 在线管理分区生命周期（ADD / TRUNCATE / DROP PARTITION）
ALTER TABLE orders ADD PARTITION (PARTITION p2027 VALUES LESS THAN (2028));
ALTER TABLE orders TRUNCATE PARTITION p2025;
ALTER TABLE orders DROP PARTITION p2025;

-- 4. 查看分区分布、保留 PARTITION BY 的建表语句与分布式执行计划
SHOW PARTITIONS FROM accounts;
SHOW CREATE TABLE orders;
EXPLAIN DISTRIBUTED SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region ORDER BY SUM(amount) DESC LIMIT 10;
```

> [!NOTE]
> **原生 Multi-Raft 未实现的遗留分区命令**：`CREATE GLOBAL [UNIQUE] INDEX` 与 `SPLIT PARTITION` 在原生 Multi-Raft 集群中未实现（执行将返回 `ERR 1235 Unsupported`）。请使用分区同位 `LOCAL` 二级索引（或将分区键纳入唯一键）以及 `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` 管理分区；`EXPLAIN DISTRIBUTED` 已完整接线，可直接用于查看下推、透传或回退执行计划。

### 10.3 跨分片强原子 2PC / Async Commit、分布式锁与透明全局 SQL

- **隔离级别、分布式行锁与死锁语义**：单机与分布式路径统一支持 `ReadCommitted`、`RepeatableRead`（默认）与 `StrictSnapshot`（汇报为 `STRICT-SNAPSHOT`），并**明确拒绝 `SERIALIZABLE`（`ERR 1235`）**。`SELECT ... FOR UPDATE` / `FOR SHARE` / `LOCK IN SHARE MODE` / `NOWAIT` / `SKIP LOCKED` 由目标键所属 **Data Raft 组 Leader** 经 `cluster.net` 内部 HMAC + 防重放 + 证书钉扎 mTLS 通道跨节点协调（通过 `LeaderAuthority` 执行 `read_index` 与租约围栏、单调 `lock_seq` 防乱序、RAII 释放守护、远端优先加锁、默认 60 秒租约（封顶 300 秒）并按 `ttl / 3` 自动续租，失租立即围栏中止事务，未匹配分区 fail-closed 拒绝，遵循 `innodb_lock_wait_timeout`）；提交 `Plan` 携带逐键冲突基线，保障跨节点 `READ COMMITTED` 与 `REPEATABLE READ + FOR UPDATE` 的一致性。交互式事务死锁（`ERR 1213`）触发 InnoDB 兼容的全事务回滚；`REPEATABLE READ` 下无锁并发写同一行遵循 MVCC 首次提交者胜出（`ERR 1020`），不实现 InnoDB 间隙锁。
- **原子批量事务（`/v1/tx/batch`）**：单分片自动走 **1PC 快速路径**；跨分片自动走 **Percolator 2PC / Async Commit**，自动附带 `X-SimpleDB-Tx-Id` 原子回执并支持 `Idempotency-Key` 幂等重放与崩溃锁恢复。
- **交互式分布式事务（`POST /v1/tx/begin`）**：支持 `repeatable_read`、`strict_snapshot` 与 `read_committed`；非索引列主键点更新走零解码原地行补丁，跨分片 2PC 后台收敛自动合批。
- **分区同位 `LOCAL` 索引、通用分布式 OLAP 优化器与宽表 HTAP**：非唯一与覆盖分区键的本地 `UNIQUE` B-Tree 二级索引以及 JSON `Inverted` 倒排索引均与基表行同分片路由（消除批量写入与单分区 DML 的跨分片 2PC，为含索引业务表解锁 `FastWrite`/`FastBatchInsert` 与原始字节 `patch_encoded_row`，Range 分区精确等值索引扫描单分片短路）。分布式 OLAP 优化器全面通用化：在线 SST 行数估算、通用标量子查询去相关与外连接转内连接、DP 连接排序、CSE 扫描/聚合复用、`RuntimeFilter` 链下推、可组合 `CompoundPlan`、通用急切连接局部聚合、`PeerGroups`、分桶溢写 Hash Join（受查询内存配额与 1 GiB 临时文件上限约束）与两阶段分布式聚合（含 `BIT_AND`/`BIT_OR`/`BIT_XOR`）；宽表 SST v4.1 PAX v2 支持至 **1,024 列**、`BlockZoneMap` 支持 **64 列**并支持向量化 `Float64`、除法与多列（`> 4`）`GROUP BY`；对于暂未下推的复杂分区表读查询，原生路由执行器自动在 QoS 配额下回退到 `SqlEngine`-over-`Store` 统一执行。
- **高吞吐批量写入**：批量 `INSERT` 经快速直写路径（`FastBatchWave` 多批合包与单锁 SST 范围存在性裁剪）在分片 Leader 原子校验唯一键，支持含 `STORED` JSON 生成列与同位二级 B-Tree / JSON 倒排索引的表（批量预热路径字典）。
- **历史版本、逻辑导出与 S3 灾备**：历史 MVCC 水位通过 `simpledb cluster gc-native` 管理，原生节点支持 `/v1/dump/sessions`（含分区表）与 `mysqldump --single-transaction`，全簇备份校验与重建通过 `verify-native-base` / `inspect-archive` / `restore-native` 执行。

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
