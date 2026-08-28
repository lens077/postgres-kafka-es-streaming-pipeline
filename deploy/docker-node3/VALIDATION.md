# node3 Elasticsearch 9 兼容性验收

本文记录 2026-08-28 在 SSH alias `node3` 上完成的实测。验收对象不是 Kubernetes `node103`，也不代表 101-103 集群已经部署该链路。

## 固定版本

| 组件 | 版本或提交 |
|---|---|
| Elasticsearch | `9.4.5` |
| analysis-ik | `9.4.5` |
| Debezium Connect | `3.6.1.Final` |
| Elasticsearch Sink | PR #940 提交 `bf11247a67aceccc21abc0ab949095a25d9733b6` |
| Sink POM 版本 | `15.2.0-SNAPSHOT` |
| Kafka broker | `4.3.1` |
| PostgreSQL | `18.6` |

PR #940 尚未发布。它不能表述为稳定版，也不能表述为已经发布的 16.0。构建同时固定源码归档 SHA-512，避免 PR 分支继续变化后产生不可追踪的镜像。

## 稳定版负向探测

Elasticsearch Sink 15.1.3 在 Elasticsearch 9.4.5 上能够注册，Connector 和 task 也能够显示 `RUNNING`。真实 PostgreSQL CDC 写入触发 bulk 请求后，Elasticsearch 9 拒绝请求：

```text
Accept version must be either version 9 or 8, but found 7 ... compatible-with=7
```

因此，状态接口只能证明 Connector 进程存活，不能证明真实写入兼容。验收必须包含一条实际 INSERT、UPDATE 和 DELETE 链路。

## PR #940 构建与单元测试

固定源码能够生成 22 个运行时 JAR，其中包含 `elasticsearch-java-8.19.19.jar`，且不包含已从 Elasticsearch 9 移除的 `elasticsearch-rest-high-level-client`。

以下不依赖嵌套 Docker 的上游测试共 70 个，全部通过：

- `ValidatorTest`
- `RetryingElasticsearchAsyncClientTest`
- `ElasticsearchClientCloseTest`

`ElasticsearchClientTest` 的 fixture 使用 Testcontainers。当前本地 Maven 容器没有挂载 Docker socket，测试在 `@BeforeAll` 阶段因找不到 Docker 环境停止，没有执行测试方法。node3 的真实 Elasticsearch 9 写入验收覆盖了本次需要验证的客户端链路。

PR 当前公开检查中的 SonarQube 门禁因新增代码覆盖率为 0% 而失败；这也是该制品必须继续标记为未发布快照的原因之一。

## ES9 与 IK 验收

部署后获得以下结果：

- Elasticsearch 版本为 `9.4.5`，所有 ES 节点均加载 `analysis-ik`。
- `ik_smart` 将「中华人民共和国国歌」切分为「中华人民共和国」和「国歌」。
- 六个业务 alias 各有且仅有一个 `is_write_index=true` 的版本化索引。
- 六份 mapping 均为 `dynamic=strict`；`text` 字段固定使用 `ik_max_word` 和 `ik_smart`。
- 独立 reindex Job 写入 13 条 SKU、7 条 SPU、21 条销售明细；三个订单表为空，按预期写入 0 条。
- reindex 后六张 PostgreSQL 表与六个 Elasticsearch alias 计数一致。
- PostgreSQL `DATE` 写入 Elasticsearch 时为 Debezium `time.precision.mode=connect` 对应的 epoch day 整数。
- Sink consumer group 共检查 18 个 topic partition，最终 lag 为 0。
- replication slot `ecommerce_cdc` 保持 active。
- `test.sh` 通过首次数据校验、bigint、INSERT、UPDATE、快速顺序、DELETE、Connect 停止期间写入和重启恢复。
- 容器 Ready 之后重新扫描 Elasticsearch 与 Connect 日志，未发现 `ERROR` 或 `FATAL`。

Elasticsearch 启动早期曾记录两条 `.security-7` primary shard 尚不可用的认证错误。安全索引恢复后错误停止；Ready 之后的验收和日志扫描均通过。

## 回档验收

运行 `rollback-es8.sh` 后确认：

- Elasticsearch 恢复为 `8.19.20`。
- Elasticsearch Sink 恢复为 `15.1.3`。
- ES8 数据卷 `ecommerce-cdc-elasticsearch-data` 和 ES9 数据卷 `ecommerce-cdc-elasticsearch-data-v9` 同时保留。
- 六表计数收敛，ES8 基线的 CDC CRUD、删除和 Connect 重启验收再次通过。

随后重新执行 ES9 部署。脚本再次完成独立全量重建、alias 切换和 lag 收敛，ES9 端到端验收再次通过。最终运行态为 Elasticsearch 9.4.5 + analysis-ik 9.4.5 + Sink `15.2.0-SNAPSHOT`。

## 剩余风险

- PR #940 可能继续变化。本仓只信任固定提交和固定 SHA-512，不跟随 PR head。
- 上游尚未发布该 Sink 版本。升级固定提交前，必须重新执行真实 bulk 写入、全量重建和回档验收。
- ES8 数据卷是回档点，不是 ES9 运行期间所有内容变更的持续镜像。长期运行后回档时，除计数检查外，还需要执行全量内容对账。
- node3 受内存限制未部署 Kibana；本次验收只覆盖 Elasticsearch、Connect、Kafka、PostgreSQL 和 reindex Job。
