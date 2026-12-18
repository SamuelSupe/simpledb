# SimpleDB 原生 Multi-Raft 集群

[第五阶段设计](PHASE5_MULTI_RAFT_DESIGN.md)说明目标协议与放行条件。以下记录各阶段已经接入的入口。旧受管配置仍使用原来的校验命令，不能把旧目录直接挂到新集群。

## 离线检查

```sh
simpledb cluster validate-native --file deploy/native/cluster.example.json
```

[示例清单](../deploy/native/cluster.example.json)使用本地回环地址模拟三个故障域，不能作为生产隔离证明。部署时为每个集群、引导作业及卷生成新的 UUID，指定真实主机标识、节点地址与独立于节点的 S3 前缀。凭据不写入清单。该命令只校验清单并输出规范化摘要及初始组布局，不创建卷、不发布恢复根、不授予成员资格。

建群时按名称排序固定 LS 的组号，Meta 使用组号 1。每组初始放置三个独立主机，第一项可用于优先发起选举，实际 Leader 由 Raft 决定。新增主机不自动获得投票权。默认 `placement=prefer_zone`，需要强制三个已知可用区时设置 `require_three_zones`。`dr.mode` 默认 `balanced`，也可显式设置 `strict`。主机地址、存储身份和角色须通过同一验证。恢复时递增代际，旧会话必须重新连接。
