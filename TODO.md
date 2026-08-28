# TODO

- [x] 创建迁移前回档提交 `0f42db0`。
- [x] 用 Elasticsearch Sink Connector 清单替代 Go 实时 Consumer。
- [x] 将 Go 程序拆成独立全量 reindex Job。
- [x] 将删除、bigint、更新语义迁移为端到端验收脚本。
- [x] 确认实际目标为 SSH `node3`，并验证宿主机 Kafka `4.3.1` 的 `SASL_SSL` listener 与 PostgreSQL `18.6`。
- [x] 在 node3 使用 Docker 部署 Elasticsearch `8.19.20`、Debezium `3.6.1.Final` 与 Elasticsearch Sink `15.1.3`。
- [x] 创建独立 Kafka SCRAM 用户与 ACL、PostgreSQL publication、版本化索引和写 alias。
- [x] 通过首次快照、bigint、INSERT、UPDATE、DELETE、快速顺序和 Connect 重启恢复验收。
- [ ] 为六张业务表补齐经过审核的 Elasticsearch 显式 mapping。
- [ ] 使用新索引 + alias 完整演练可清理孤儿文档的无损重建流程。
