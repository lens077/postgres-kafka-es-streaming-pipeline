# TODO

- [x] 创建迁移前回档提交 `0f42db0`。
- [x] 用 Elasticsearch Sink Connector 清单替代 Go 实时 Consumer。
- [x] 将 Go 程序拆成独立全量 reindex Job。
- [x] 将删除、bigint、更新语义迁移为端到端验收脚本。
- [x] 确认实际目标为 SSH `node3`，并验证宿主机 Kafka `4.3.1` 的 `SASL_SSL` listener 与 PostgreSQL `18.6`。
- [x] 在 node3 使用 Docker 部署 Elasticsearch `8.19.20`、Debezium `3.6.1.Final` 与 Elasticsearch Sink `15.1.3`。
- [x] 创建独立 Kafka SCRAM 用户与 ACL、PostgreSQL publication、版本化索引和写 alias。
- [x] 通过首次快照、bigint、INSERT、UPDATE、DELETE、快速顺序和 Connect 重启恢复验收。
- [x] 为六张业务表补齐 `dynamic=strict` 显式 mapping，并将中文文本强制绑定 IK analyzer。
- [x] 创建 ES9 升级前回档提交 `87a8ad4`，保留 ES8 数据卷。
- [x] 固定构建 PR #940 提交 `bf11247a67aceccc21abc0ab949095a25d9733b6` 的 Sink `15.2.0-SNAPSHOT`。
- [x] 在 node3 部署 Elasticsearch `9.4.5` + `analysis-ik` `9.4.5`，完成独立全量重建和 alias 原子切换。
- [x] 通过 IK、六表计数、bigint、CRUD、删除、快速顺序、Connect 重启、slot 和 Kafka offset/lag 验收。
- [x] 实际回档到 ES `8.19.20` + Sink `15.1.3`，通过基线验收后再次升级并复验 ES9。
- [ ] 上游发布正式支持 Elasticsearch 9 的 Sink 后，重新执行兼容性与回档验收，再替换 PR #940 快照。
