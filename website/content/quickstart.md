用单机模式启动一个临时数据库，打开内置的 SimpleDB Studio，再通过 HTTP 执行第一条查询。整个过程不需要部署 etcd 或其他协调服务。

## 1. 编译服务端

准备支持 Rust Edition 2024 的稳定版工具链，以及 C 编译器、CMake、Protobuf 编译器和开发库。已有源码时，直接在仓库根目录执行最后一行。

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb
cargo build --release --locked --bin simpledb --bin simpledb-cli
```

## 2. 启动单机实例

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage memory://
```

进程启动后，在本机浏览器打开 [SimpleDB Studio](http://127.0.0.1:8000/ui) 或 [交互式 API 文档](http://127.0.0.1:8000/v1/docs)。保留这个终端，在另一个终端执行下一步。

> `memory://` 仅用于临时体验。进程重启后需要保留数据时，请将存储地址替换为 `file:///tmp/simpledb-demo`，或参考[存储 URI 规范](docs/concepts.html#part-2)配置持久化目录和对象存储。

## 3. 执行第一条查询

```bash
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT 1 + 1 AS result"}'
```

确认响应中的 `rows` 为 `[[2]]`。也可以在 Studio 中新建查询标签页，输入 `SELECT 1 + 1 AS result` 并点击「运行」。参阅 [Studio 控制台](docs/studio.html) 了解连接设置、参数绑定和结果导出。

## 4. 写入并读取 JSON

在 Studio 中依次执行下面的语句。最后一条查询会返回城市名 `Shanghai`。

```sql
CREATE TABLE users (
  id BIGINT PRIMARY KEY,
  profile JSON
);

INSERT INTO users VALUES (1, '{"city":"Shanghai"}');
SELECT profile->>'$.city' AS city FROM users WHERE id = 1;
```

继续阅读 [SQL 与 JSONB](docs/sql.html) 了解索引和事务，或通过 [MySQL 代理](docs/proxy.html) 连接现有客户端。体验结束后，在服务端终端按 `Ctrl+C` 退出。
