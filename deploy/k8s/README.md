# SimpleDB Kubernetes 部署指南

三个 DataNode 交错部署、一主一热备和双 Router 请使用 [multi-ls-ha](overlays/multi-ls-ha/README.md)。该示例复用 S3 与三成员 etcd，增加受管配置、初始化 Job 和独立就绪检查。下面两种方案面向非受管部署，任选一种，避免在同一命名空间叠加应用。

本目录提供基于 **Kustomize**（`kubectl apply -k` 原生支持，无需额外工具）的两套 SimpleDB Kubernetes 生产部署方案，底层统一采用存算分离架构：

- **方案一：`overlays/s3-only`** —— **纯 S3（ObjectStore Lease HA）**，零外部协调器依赖，运维最简单；
- **方案二：`overlays/s3-etcd`** —— **S3 + etcd v3（Production HA）**，提供毫秒级 Watch 切主、严格线性一致元数据与 Epoch 围栏（默认内含 3 节点 etcd StatefulSet，也支持对接外部已有 etcd 集群）。

---

## 1. 两套方案对比与选型

| 维度 | 方案一：`overlays/s3-only`（纯 S3） | 方案二：`overlays/s3-etcd`（S3 + etcd v3） |
|---|---|---|
| **持久层（WAL / SSTable）** | AWS S3 / MinIO / R2 / Ceph RGW | AWS S3 / MinIO / R2 / Ceph RGW |
| **协调器（HA Lease / 元数据）** | 对象存储条件写（`If-None-Match: *`） | etcd v3（`--etcd-mode=full`） |
| **故障切主延迟（RTO）** | 秒级（`lease_ttl_ms`，默认 ~3s） | 毫秒级（etcd Lease Watch 即时触发） |
| **外部组件与 PVC 需求** | 无额外组件；SimpleDB 节点仅用 `emptyDir` | 3 节点 etcd（每节点 10Gi PVC）或对接外部 etcd |
| **对象存储前提** | **必须支持 `If-None-Match: *` 条件写** | S3 仅承载不可变 WAL/SSTable 对象，元数据走 etcd |
| **适用场景** | Serverless / 极简运维 / 开发测试 / 中小规模生产 | 核心生产 OLTP / 低 RTO 要求 / 高频写入与严格围栏 |

### 核心编排设计
- **对称式数据节点 `StatefulSet`（`simpledb-node`，默认 3 副本）**：
  - 配合 `publishNotReadyAddresses: true` 的 Headless Service（`simpledb-nodes-headless`），为每个 Pod 提供固定可解析 DNS（`simpledb-node-{0,1,2}.simpledb-nodes-headless.<ns>.svc.cluster.local:8080`）。
  - 所有节点统一以 `simpledb replica --ha-enabled --auto-promote` 启动：冷启动后自动选出 1 个 Primary、其余 2 个为 Replica；主节点滚动重启或宕机时，备节点自动热升主，旧主重启后自然以 Replica 身份回归，且 Replica 会通过 HA Lease 自动重连新主 SSE WAL 流。
- **无状态代理层 `Deployment`（`simpledb-router`，默认 2 副本）**：
  - 通过 `--topology-storage` 将多 Cell 拓扑持久化到 S3 并每 2 秒同步，配合 HA Lease Watcher 自动感知切主，并将切主后重启恢复的旧主自动纳入只读副本池。
- **K8s 优雅停机与安全基线**：
  - 进程原生捕获 `SIGTERM` / `SIGINT`，配合 `preStop: sleep 5`、`SIMPLEDB_SHUTDOWN_DRAIN_MS=5000` 和 `terminationGracePeriodSeconds: 30`，实现流量摘除 → 在途请求排空 → WAL 刷盘 → 主动撤销 HA Lease。
  - 非 root 运行（UID `10001`）、`readOnlyRootFilesystem: true`、`PodAntiAffinity`、`PodDisruptionBudget`。

---

## 2. 目录结构

```text
deploy/k8s/
├── README.md                          # 本文档
├── base/                              # 公共基础编排（StatefulSet / Router / Service / PDB / ConfigMap）
│   ├── kustomization.yaml
│   ├── namespace.yaml
│   ├── serviceaccount.yaml
│   ├── configmap.yaml                 # simpledb.json 与基础环境变量
│   ├── nodes-headless-service.yaml
│   ├── nodes-statefulset.yaml
│   ├── router-deployment.yaml
│   ├── router-service.yaml
│   └── pdb.yaml
├── overlays/
│   ├── s3-only/                       # 方案一：纯 S3（ObjectStore HA）
│   │   ├── kustomization.yaml
│   │   └── secret-s3.yaml
│   └── s3-etcd/                       # 方案二：S3 + etcd v3（Production HA）
│       ├── kustomization.yaml
│       ├── etcd-service.yaml
│       ├── etcd-statefulset.yaml
│       ├── etcd-pdb.yaml
│       ├── patch-nodes.yaml
│       ├── patch-router.yaml
│       ├── secret-s3-etcd.yaml
│       └── coord-bootstrap-job.yaml   # 可选：从 s3-only 无损迁移至 s3-etcd 的一次性 Job
└── addons/
    ├── minio-dev.yaml                 # 可选：集群内测试用 MinIO（含自动建桶 Job）
    └── servicemonitor.yaml            # 可选：Prometheus Operator ServiceMonitor
```

---

## 3. 前置准备：构建并推送容器镜像

在仓库根目录使用多阶段 [Dockerfile](../../Dockerfile) 构建镜像（已内置 `simpledb`、`simpledb-cli`、Embedded Studio UI 与 OpenAPI 文档）：

```bash
docker build -t <your-registry>/simpledb:v2.1.0 .
docker push <your-registry>/simpledb:v2.1.0
```

> 本地 kind / minikube / OrbStack 集群可直接加载本地镜像（例如 `kind load docker-image simpledb:v2.1.0`），无需推送远程仓库。
>
> **v2.0.0 分布式扩展与多云存储提示**：除 `s3://` 外，`SIMPLEDB_STORAGE` 原生支持 `gs://`（GCS）、`azblob://`（Azure Blob）、`oss://`（阿里云 OSS）与 `r2://`（Cloudflare R2）；可通过 `SIMPLEDB_COMPACTION_IO_LIMIT_BPS` 限制后台 Compaction 带宽，并在 Router 上设置 `SIMPLEDB_DISTRIBUTED=true`（搭配 `s3-etcd` 协调器或独立 `simpledb tso` 服务）开启跨 Cell 分区表、原生 Percolator 2PC / Async Commit 与全局 SQL。

---

## 4. 部署方案一：纯 S3（`overlays/s3-only`）

### 4.1 修改镜像、S3 地址与密钥
1. 编辑 `deploy/k8s/overlays/s3-only/kustomization.yaml`：
   - 修改 `images` 为你的镜像地址；
   - 修改 `SIMPLEDB_STORAGE`、`SIMPLEDB_HA_STORAGE`、`SIMPLEDB_TOPOLOGY_STORAGE`、`AWS_REGION`；
   - 若使用 MinIO / Cloudflare R2 / Ceph RGW，设置 `AWS_ENDPOINT_URL`（如 `http://minio.simpledb.svc.cluster.local:9000`）；使用 AWS 原生 S3 时保持 `AWS_ENDPOINT_URL=` 为空。
2. 编辑 `deploy/k8s/overlays/s3-only/secret-s3.yaml`，替换 `SIMPLEDB_ADMIN_TOKEN`、`SIMPLEDB_ROUTER_ADMIN_TOKEN` 与 S3 AK/SK。
   - **AWS EKS IRSA 推荐**：将 `AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY` 留空，并为 `base/serviceaccount.yaml` 添加 `eks.amazonaws.com/role-arn` 注解，SimpleDB 会自动走 AWS IAM 角色链路。

### 4.2 一键部署
```bash
# 预览最终渲染清单
kubectl kustomize deploy/k8s/overlays/s3-only

# 部署到集群
kubectl apply -k deploy/k8s/overlays/s3-only

# 观察 Pod 就绪状态
kubectl -n simpledb get pods -w
```

---

## 5. 部署方案二：S3 + etcd v3（`overlays/s3-etcd`）

### 5.1 使用内置 3 节点 etcd（默认）
1. 编辑 `deploy/k8s/overlays/s3-etcd/kustomization.yaml` 中的镜像地址与 S3 配置；
2. 编辑 `deploy/k8s/overlays/s3-etcd/secret-s3-etcd.yaml` 替换管理员 Token 与 S3 凭证；
3. 确认集群存在默认 `StorageClass`（etcd StatefulSet 为每个成员申请 `10Gi` PVC）；
4. 执行部署：

```bash
# 预览最终渲染清单
kubectl kustomize deploy/k8s/overlays/s3-etcd

# 部署 3 节点 etcd + 3 节点 SimpleDB + 2 节点 Router
kubectl apply -k deploy/k8s/overlays/s3-etcd

# 观察 etcd 与 SimpleDB 启动状态
kubectl -n simpledb get pods,pvc -w
```

### 5.2 对接已有外部 etcd 集群（可选）
如果你已有独立维护的外部 etcd v3 集群：
1. 从 `deploy/k8s/overlays/s3-etcd/kustomization.yaml` 的 `resources` 中移除 `etcd-service.yaml`、`etcd-statefulset.yaml`、`etcd-pdb.yaml`；
2. 将 `SIMPLEDB_ETCD_ENDPOINTS` 修改为外部 etcd 地址列表（逗号分隔，支持 `https://`）；
3. 如外部 etcd 开启了认证或 TLS/mTLS：
   - 在 `secret-s3-etcd.yaml` 中配置 `SIMPLEDB_ETCD_USERNAME` / `SIMPLEDB_ETCD_PASSWORD`；
   - 挂载证书 Secret 并在 `simpledb-node` 与 `simpledb-router` 参数中增加 `--etcd-ca-cert`、`--etcd-client-cert`、`--etcd-client-key`。

### 5.3 从方案一（`s3-only`）无损升级到方案二（`s3-etcd`）
已有运行在纯 S3 模式的数据，无需拷贝任何 SSTable/WAL 对象，仅需短暂停写窗口执行元数据注册：

```bash
# 1. 部署 etcd 集群（若尚未部署）
kubectl apply -f deploy/k8s/overlays/s3-etcd/etcd-service.yaml
kubectl apply -f deploy/k8s/overlays/s3-etcd/etcd-statefulset.yaml
kubectl -n simpledb rollout status statefulset/simpledb-etcd

# 2. 临时将 SimpleDB 数据节点缩容至 0（停写窗口）
kubectl -n simpledb scale statefulset/simpledb-node --replicas=0

# 3. 按实际存储桶修改 coord-bootstrap-job.yaml 后运行无损元数据迁移 Job
kubectl apply -f deploy/k8s/overlays/s3-etcd/coord-bootstrap-job.yaml
kubectl -n simpledb logs -f job/simpledb-coord-bootstrap

# 4. 切换应用 s3-etcd overlay 并恢复 3 副本
kubectl apply -k deploy/k8s/overlays/s3-etcd
kubectl -n simpledb scale statefulset/simpledb-node --replicas=3
```

---

## 6. 无 AWS 环境本地快速体验（内置 MinIO）

可在 kind / minikube / OrbStack / Docker Desktop 中直接拉起测试用 MinIO：

```bash
# 1. 部署 MinIO 并自动创建 simpledb 桶
kubectl apply -f deploy/k8s/addons/minio-dev.yaml
kubectl -n simpledb wait --for=condition=complete job/minio-init-bucket --timeout=120s

# 2. 在选定 overlay 的 kustomization.yaml 中设置：
#    AWS_ENDPOINT_URL=http://minio.simpledb.svc.cluster.local:9000
#    并在对应 secret 中设置：
#    AWS_ACCESS_KEY_ID=minioadmin
#    AWS_SECRET_ACCESS_KEY=minioadmin123

# 3. 部署 s3-only 或 s3-etcd
kubectl apply -k deploy/k8s/overlays/s3-etcd
```

---

## 7. 验证部署、访问 Studio UI 与故障演练

### 7.1 端口转发与健康检查
```bash
kubectl -n simpledb port-forward svc/simpledb-router 8000:8000
```

在另一个终端检查集群状态（应看到 `primary_healthy: true` 且 `healthy_replicas: 2`）：
```bash
curl -s http://127.0.0.1:8000/v1/health | jq .
```

打开浏览器即可直接访问内置 **SimpleDB Studio** 与 **OpenAPI 文档**：
- Studio UI：`http://127.0.0.1:8000/ui`
- OpenAPI 文档：`http://127.0.0.1:8000/v1/docs`

### 7.2 创建租户并验证读写分离
```bash
ADMIN_TOKEN="replace-with-strong-admin-token"

# 1. 创建租户并获取 API Key
API_KEY=$(curl -s -X POST http://127.0.0.1:8000/v1/admin/tenants \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"slug": "app1"}' | jq -r '.initial_api_key')

# 2. 建表与写入（自动路由至当前 Primary）
curl -s http://127.0.0.1:8000/v1/query \
  -H "X-DB-Tenant: app1" \
  -H "Authorization: Bearer ${API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"sql": "CREATE TABLE items (id BIGINT PRIMARY KEY, name VARCHAR(64))"}'

curl -i -s http://127.0.0.1:8000/v1/query \
  -H "X-DB-Tenant: app1" \
  -H "Authorization: Bearer ${API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"sql": "INSERT INTO items VALUES (1, '\''hello-k8s'\'')"}'

# 3. 因果只读查询（通过 X-DB-Readonly: 1 路由到 Replica）
curl -i -s http://127.0.0.1:8000/v1/query \
  -H "X-DB-Tenant: app1" \
  -H "Authorization: Bearer ${API_KEY}" \
  -H "X-DB-Readonly: 1" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM items WHERE id = 1"}'
```

### 7.3 验证自动故障切主与滚动重启
```bash
# 查看当前 Primary Pod
curl -s http://127.0.0.1:8000/v1/health | jq '.primary_url'

# 删除当前主节点 Pod（例如 simpledb-node-0）
kubectl -n simpledb delete pod simpledb-node-0

# 观察切主与恢复：备节点立即升主，simpledb-node-0 重建后自动作为 Replica 回归
watch -n 1 'curl -s http://127.0.0.1:8000/v1/health'

# 验证整组 StatefulSet 滚动重启
kubectl -n simpledb rollout restart statefulset/simpledb-node
kubectl -n simpledb rollout status statefulset/simpledb-node
```

---

## 8. 运维扩展与监控

- **Prometheus 监控**：如集群安装了 Prometheus Operator，可直接启用：
  ```bash
  kubectl apply -f deploy/k8s/addons/servicemonitor.yaml
  ```
- **水平扩展只读副本**：
  1. 扩容 StatefulSet：`kubectl -n simpledb scale statefulset/simpledb-node --replicas=4`
  2. 注册新副本到 Router（无需重启 Router，拓扑自动持久化到 S3 并同步至所有 Router 副本）：
     ```bash
     curl -X POST http://127.0.0.1:8000/v1/router/cells/cell-1/replicas \
       -H "Authorization: Bearer ${ADMIN_TOKEN}" \
       -H "Content-Type: application/json" \
       -d '{"url": "http://simpledb-node-3.simpledb-nodes-headless.simpledb.svc.cluster.local:8080"}'
     ```
- **水平扩展 Router**：无状态部署，直接 `kubectl -n simpledb scale deployment/simpledb-router --replicas=4` 或配置 HPA 即可。
- **TLS / mTLS**：将证书 Secret 挂载到 `/etc/simpledb/tls`，并在容器启动参数中追加 `--tls-cert`、`--tls-key`（可选 `--tls-client-ca`、`--tls-ca`、`--tls-client-cert`、`--tls-client-key`），同时将 `SIMPLEDB_ADVERTISE_URL`、`SIMPLEDB_ROUTER_URL` 与 Router 的 `--primary`/`--replicas` 协议改为 `https://`。
