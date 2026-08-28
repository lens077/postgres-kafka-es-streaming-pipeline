# PostgreSQL CDC to Elasticsearch

本仓库部署 PostgreSQL -> Debezium -> Kafka -> Elasticsearch 的 CDC 链路。实时写入由 Confluent Elasticsearch Sink Connector 承担；Go 程序只作为按需执行的全量重建 Job，不再常驻消费 Kafka。

```text
PostgreSQL WAL
  -> Debezium PostgreSQL Connector 3.6.1.Final
  -> Kafka 4.3.x
  -> Elasticsearch Sink Connector
     - Strimzi 清单：15.1.3 + Elasticsearch 8.x
     - node3 Docker：PR #940 @ bf11247（15.2.0-SNAPSHOT）+ Elasticsearch 9.4.5
  -> Elasticsearch alias

PostgreSQL -> 独立 Go reindex Job -> 版本化索引 -> alias 原子切换
```

## 语义保证

- Kafka record key 作为 Elasticsearch `_id`，重复投递为幂等覆盖。
- `write.method=INSERT` 保持原 Go Consumer 的完整文档替换语义，避免字段删除后旧值残留。
- Debezium `delete-to-tombstone` 配合 Sink `behavior.on.null.values=DELETE`，删除 PostgreSQL 行时同步删除 ES 文档。
- Sink 使用 Kafka offset 作为 Elasticsearch external version，过期或乱序事件不会覆盖新状态。
- `max.in.flight.requests=1` 保守限制批量请求并发；吞吐验证后再调整。
- malformed document 默认使任务失败并保留 offset，不静默丢弃。DLQ 只用于诊断，不把坏数据当成功。
- Strimzi 索引由 bootstrap Job 预创建；node3 的六个业务索引使用 `dynamic=strict` 显式 mapping。中文文本固定使用 `ik_max_word` 建索引，并使用 `ik_smart` 查询。

## 目录

- `deploy/connect/kafka-connect.yml`：包含 Debezium 与 ES Sink 插件的 Strimzi KafkaConnect。
- `deploy/connect/postgres-source.yml`：Debezium PostgreSQL Source Connector。
- `deploy/connect/elasticsearch-sink.yml`：Elasticsearch Sink Connector。
- `deploy/postgres/bootstrap.sql`：publication 和最小读取权限示例。
- `deploy/elasticsearch/`：index template 与目标索引初始化 Job。
- `deploy/reindex/job.yml`：独立全量重建 Job。
- `deploy/docker-node3/`：SSH `node3` 的 Docker Compose 部署、全量重建、回档、端到端测试和 `VALIDATION.md` 实测记录。
- `tests/manifest_contract_test.go`：锁定主键、覆盖、删除、顺序和显式索引映射配置。
- `tests/acceptance/verify.sh`：insert/update/bigint/delete 端到端迁移验收。

## 版本

| 组件 | 固定版本 | 说明 |
|---|---:|---|
| Kafka Connect runtime | 4.3.0 | 必须与实际 Kafka/Strimzi 支持矩阵核对 |
| Debezium PostgreSQL | 3.6.1.Final | 3.6 最新稳定维护版 |
| Elasticsearch Sink（Strimzi） | 15.1.3 | 稳定版；只用于 Elasticsearch 7/8 |
| Elasticsearch Sink（node3） | 15.2.0-SNAPSHOT | 未发布；固定 PR #940 提交 `bf11247a67aceccc21abc0ab949095a25d9733b6` |
| Elasticsearch（Strimzi） | 8.19.20 | 与稳定版 Sink 兼容 |
| Elasticsearch（node3） | 9.4.5 | 强依赖 `analysis-ik` 9.4.5 |
| Go | 1.26.1 | 只构建 reindex Job |

不要使用 `latest`。`deploy/connect/kafka-connect.yml` 为 Strimzi 固定稳定版下载 URL 和 SHA-512。node3 因稳定版 Sink 15.1.3 的真实 bulk 写入与 Elasticsearch 9 不兼容，明确固定未发布的 PR #940 源码提交及 SHA-512。PR 当前 POM 版本是 `15.2.0-SNAPSHOT`，不是已发布的 16.0，也不能表述为稳定版。

## node3 Docker 部署

`deploy/docker-node3/` 只操作 SSH alias `node3`。该路径不会验证名为 `node103` 的 Kubernetes 节点，也不代表 101-103 集群已经部署 CDC。

固定制品如下：

| 制品 | 固定值 |
|---|---|
| `analysis-ik` | `9.4.5`，SHA-512 `0ba0b122dd72047fa7f6d33f90267995f0fa5aa17a3a0f8cca40c969822d781dfbb889ae95447ab033390f03277712010c01b12ccad5a3e8ebe4a7fff23dbd04` |
| Sink 源码 | PR #940 提交 `bf11247a67aceccc21abc0ab949095a25d9733b6`，SHA-512 `e3689ead1f248cdcc0761b5716de14cf2bfd3ec9d64a081c4992f9173f75728cad582e22d11299842ac22af7af94c1ca166c7c25bfb1e979b6af0d78f4a59d12` |
| ES9 数据卷 | `ecommerce-cdc-elasticsearch-data-v9` |
| 保留的 ES8 数据卷 | `ecommerce-cdc-elasticsearch-data` |

警告：不要运行 `docker compose down -v`，也不要删除以上两个数据卷。IK 插件申请 `outbound_network` entitlement，用于上游支持的远程词典功能；当前构建保留上游权限声明。

从仓库执行部署：

```bash
./deploy/docker-node3/deploy.sh
```

如果脚本检测到正在运行的 Elasticsearch 8，它按以下顺序迁移：

1. 构建 ES9 + IK、PR #940 Sink 和独立 reindex 镜像。构建失败时不切换运行容器。
2. 暂停 Sink，再使用独立 ES9 数据卷启动 Elasticsearch 9.4.5。
3. 验证每个 ES 节点都加载 `analysis-ik`，创建严格 mapping、模板和最小权限用户。
4. 保持 Debezium Source 运行，将六张表全量写入唯一版本化索引。
5. 核对 PostgreSQL 与 Elasticsearch 计数，原子切换六个 alias。
6. 恢复 Sink，并等待积压事件处理完成。

迁移过程中任一步失败时，`install.sh` 使用保留的 ES8 数据卷和稳定版 Sink 自动回档。手工全量重建使用同一受控流程：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && ./reindex.sh'
```

运行端到端验收：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && ./test.sh'
```

验收会产生并清理保留 ID 的测试行，覆盖 ES9 版本、IK 分词、严格 mapping、六表计数、bigint、INSERT、UPDATE、DELETE、快速顺序、Connect 重启、replication slot 和 Kafka offset 恢复。Connector 的 `RUNNING` 状态不能替代真实写入；稳定版 15.1.3 在 ES9 上曾保持 `RUNNING`，实际 bulk 请求却因 `compatible-with=7` 被拒绝。完整实测证据与剩余风险见 `deploy/docker-node3/VALIDATION.md`。

需要显式回到 ES8 时执行：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && ./rollback-es8.sh'
```

回档脚本不会删除 ES9 数据卷。脚本恢复 Elasticsearch 8.19.20 和 Sink 15.1.3，并检查六表计数；如果内容可能在 ES9 运行期间发生长期变更，还必须完成一次全量内容对账，不能只依赖计数相同。

## Kubernetes 部署前置

1. Kafka 已运行，且 Kafka Connect 能访问 bootstrap service。
2. Strimzi Operator 支持 `kafka.strimzi.io/v1`、Kafka 4.3.0 和 build 插件。
3. PostgreSQL `wal_level=logical`，管理员已经创建 publication。
4. Elasticsearch 目标索引已经由 bootstrap Job 创建。
5. `kafka` namespace 中已有 `tcr-registry-secret`，用于推送 Connect build 镜像。
6. 凭据通过 Secret 或 ExternalSecret 创建，不提交真实值。

示例 Secret 结构见 `deploy/connect/secrets.example.yml`。该文件只有占位符，不可直接用于生产。当前集群已经安装 External Secrets + OpenBao，推荐先在 OpenBao 写入 `ecommerce/cdc/postgres` 和 `ecommerce/cdc/elasticsearch`，再应用 `deploy/secrets/externalsecrets.yml`。它会分别在 `kafka`、`ecommerce`、`search` namespace 物化所需 Secret，避免误以为 Secret 可以跨 namespace 使用。

KafkaConnect 使用文件 ConfigProvider 读取以下 Secret：

```text
ecommerce-cdc-postgres/credentials.properties
ecommerce-cdc-elasticsearch/credentials.properties
```

reindex Job 所在的 `ecommerce` namespace 需要等价的 `username`、`password` Secret。ES bootstrap Job 在 `search` namespace 也需要 ES Secret。Secret 不跨 namespace。

## 部署顺序

先根据真实集群修改以下地址和资源名：

- Kafka bootstrap：`my-cluster-kafka-bootstrap.kafka.svc:9092`
- PostgreSQL：`pg-main-rw.postgresql.svc:5432`
- Elasticsearch：`elasticsearch.search.svc:9200`
- 数据库、schema、table 列表
- Connector 目标索引 mapping

先运行 preflight。它会在 context、Strimzi CRD、namespace、Kafka/ES 可达性或 PostgreSQL logical WAL 不符合时拒绝继续：

```bash
EXPECTED_CONTEXT='<目标 context>' \
KAFKA_BOOTSTRAP='<实际 bootstrap host:port>' \
ES_URL='<实际 Elasticsearch URL>' \
./scripts/preflight.sh
```

Kafka 如果是 Strimzi 管理的集群，渲染基础清单；如果是 node3 宿主机或其他外部 Kafka，先修改 EndpointSlice 地址并渲染 overlay：

```bash
./scripts/render.sh strimzi-kafka > /tmp/cdc-connect.yml
KAFKA_EXTERNAL_IP='<实际 Kafka IP>' \
  ./scripts/render.sh external-kafka > /tmp/cdc-connect-external.yml
```

外部 Kafka 不只要开放 bootstrap `9092`，其 `advertised.listeners` 返回的 broker 地址也必须能从 Kafka Connect Pod 访问。

通过后执行：

```bash
# 1. 管理员创建 publication，并为 debezium_user 授权
psql "$ADMIN_PG_DSN" -v ON_ERROR_STOP=1 -f deploy/postgres/bootstrap.sql

# 2. 从 OpenBao 物化受管 Secret；不要 apply 示例占位符
kubectl apply -f deploy/secrets/externalsecrets.yml
kubectl -n kafka wait externalsecret/ecommerce-cdc-postgres --for=condition=Ready --timeout=2m
kubectl -n kafka wait externalsecret/ecommerce-cdc-elasticsearch --for=condition=Ready --timeout=2m

# 3. 安装 Connect，再等待 build 和 Pod Ready
kubectl apply -f deploy/connect/kafka-connect.yml
kubectl -n kafka wait kafkaconnect/cdc-connect --for=condition=Ready --timeout=20m

# 4. 创建索引和模板
kubectl apply -f deploy/elasticsearch/index-template.yml
kubectl apply -f deploy/elasticsearch/index-bootstrap-job.yml
kubectl -n search wait job/ecommerce-es-index-bootstrap --for=condition=Complete --timeout=5m

# 5. 启动 Source 和 Sink
kubectl apply -f deploy/connect/postgres-source.yml
kubectl apply -f deploy/connect/elasticsearch-sink.yml
kubectl -n kafka get kafkaconnector
```

切换期间先停止旧 Go Consumer，确认同一 consumer/sink 不会并行写同一索引，再启动 ES Sink。不要同时运行旧 Deployment 和新 Connector。

## 全量重建

实时 Sink 和全量重建必须分开执行。不要恢复旧的 `REINDEX_THEN_LIVE` 启动模式。

```bash
kubectl -n ecommerce delete job ecommerce-es-reindex --ignore-not-found
kubectl apply -f deploy/reindex/job.yml
kubectl -n ecommerce logs -f job/ecommerce-es-reindex
kubectl -n ecommerce wait job/ecommerce-es-reindex --for=condition=Complete --timeout=30m
```

reindex 必须设置唯一的 `ES_INDEX_SUFFIX`，例如 `_v20260828`，并写入新索引。完成计数与抽样校验后用 alias 原子切换：

```bash
ES_URL='http://elasticsearch.search.svc:9200' \
ES_INDEX_SUFFIX='_v20260828' \
./scripts/switch-aliases.sh
```

实时 Sink 写入固定 alias，禁止直接写版本化索引名。该流程会自然排除旧索引中的孤儿文档；旧版本索引在观察期结束后再人工删除。全量扫描期间仍可能产生新 CDC 事件，因此必须按「暂停 Sink -> 完成 reindex -> 校验目标索引 -> 原子切换 alias -> 恢复 Sink -> 等待 lag 归零」执行。不要在 alias 切换前恢复 Sink，否则扫描期间的 CDC 事件可能只写入旧索引。

## 验收

基础验证：

```bash
go test ./...
go vet ./...
go build ./cmd/reindex
bash -n tests/acceptance/verify.sh
./scripts/validate-manifests.sh
```

端到端验收必须使用独立测试 schema、publication、slot、topic 和 index。先创建测试表和 `ecommerce_cdc_acceptance` publication，再 apply `tests/acceptance/connectors.yml`，不要把测试表加入生产 publication：

```bash
# 创建 cdc_acceptance.rows 后由管理员执行：
# CREATE PUBLICATION ecommerce_cdc_acceptance FOR TABLE cdc_acceptance.rows;
kubectl apply -f tests/acceptance/connectors.yml

export PG_DSN='postgres://cdc_test:...@pg-host:5432/ecommerce?sslmode=require'
export ES_URL='http://elasticsearch.search.svc:9200'
export CONNECT_URL='http://cdc-connect-connect-api.kafka.svc:8083'
export ES_USERNAME='cdc_sink'
export ES_PASSWORD='...'
./tests/acceptance/verify.sh
```

验收覆盖：

- INSERT 后文档出现；
- UPDATE 完整覆盖；
- bigint 主键保持精确；
- DELETE tombstone 删除 ES 文档；
- Connector task 没有进入 `FAILED`。

## 回档

两级回档提交如下：

```text
87a8ad4 chore(deploy): snapshot before Elasticsearch 9 IK upgrade
0f42db0 chore: snapshot before Elasticsearch sink migration
```

- 需要恢复 ES8 + Sink 15.1.3 的代码时，从 `87a8ad4` 创建分支。运行时优先使用 `deploy/docker-node3/rollback-es8.sh`，以保留当前工作树和 ES9 数据卷。
- 需要恢复旧 Go Consumer 时，从 `0f42db0` 创建分支。

不要在当前分支执行 destructive reset：

```bash
git switch -c rollback/es8 87a8ad4
git switch -c rollback/go-consumer 0f42db0
```
