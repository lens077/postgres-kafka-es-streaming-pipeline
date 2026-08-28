# TODO

- [x] 创建迁移前回档提交 `0f42db0`。
- [x] 用 Elasticsearch Sink Connector 清单替代 Go 实时 Consumer。
- [x] 将 Go 程序拆成独立全量 reindex Job。
- [x] 将删除、bigint、更新语义迁移为端到端验收脚本。
- [ ] 确认 101～103 集群 Kafka 的真实 bootstrap 地址或恢复对应 kubeconfig context；当前 context 实测无 Kafka/Strimzi/ES，现有搜索链路是 NATS + Meilisearch。
- [ ] 在目标集群创建 Secret、publication、Connect 与 Elasticsearch 后执行端到端验收。
- [ ] 为六张业务表补齐经过审核的 Elasticsearch 显式 mapping。
- [ ] 使用新索引 + alias 实现可清理孤儿文档的无损重建流程。
