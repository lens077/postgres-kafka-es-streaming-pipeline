# PostgreSQL CDC to Elasticsearch

本仓库部署 PostgreSQL -> Debezium -> Kafka -> Elasticsearch 的 CDC 链路。实时写入由 Confluent Elasticsearch Sink Connector 承担；Go 程序只作为按需执行的全量重建 Job，不再常驻消费 Kafka。

```text
PostgreSQL WAL
  -> Debezium PostgreSQL Connector 3.6.1.Final
  -> Kafka 4.3.x
  -> Elasticsearch Sink Connector 15.1.3
  -> Elasticsearch 8.x

PostgreSQL -> Go reindex Job -> Elasticsearch（首次恢复或人工重建）
```

## 语义保证

- Kafka record key 作为 Elasticsearch `_id`，重复投递为幂等覆盖。
- `write.method=INSERT` 保持原 Go Consumer 的完整文档替换语义，避免字段删除后旧值残留。
- Debezium `delete-to-tombstone` 配合 Sink `behavior.on.null.values=DELETE`，删除 PostgreSQL 行时同步删除 ES 文档。
- Sink 使用 Kafka offset 作为 Elasticsearch external version，过期或乱序事件不会覆盖新状态。
- `max.in.flight.requests=1` 保守限制批量请求并发；吞吐验证后再调整。
- malformed document 默认使任务失败并保留 offset，不静默丢弃。DLQ 只用于诊断，不把坏数据当成功。
- 索引由 bootstrap Job 预创建；生产 mapping 应按业务字段扩展 `deploy/elasticsearch/index-template.yml`。

## 目录

- `deploy/connect/kafka-connect.yml`：包含 Debezium 与 ES Sink 插件的 Strimzi KafkaConnect。
- `deploy/connect/postgres-source.yml`：Debezium PostgreSQL Source Connector。
- `deploy/connect/elasticsearch-sink.yml`：Elasticsearch Sink Connector。
- `deploy/postgres/bootstrap.sql`：publication 和最小读取权限示例。
- `deploy/elasticsearch/`：index template 与目标索引初始化 Job。
- `deploy/reindex/job.yml`：独立全量重建 Job。
- `deploy/docker-node3/`：SSH `node3` 的 Docker Compose 部署与端到端测试。
- `tests/manifest_contract_test.go`：锁定主键、覆盖、删除、顺序和显式索引映射配置。
- `tests/acceptance/verify.sh`：insert/update/bigint/delete 端到端迁移验收。

## 版本

| 组件 | 固定版本 | 说明 |
|---|---:|---|
| Kafka Connect runtime | 4.3.0 | 必须与实际 Kafka/Strimzi 支持矩阵核对 |
| Debezium PostgreSQL | 3.6.1.Final | 3.6 最新稳定维护版 |
| Elasticsearch Sink | 15.1.3 | 支持 Kafka/Connect 3.9+ 与 Elasticsearch 7/8 |
| Elasticsearch | 8.19.20 | node3 Docker 使用最新兼容 8.x 补丁版 |
| Go | 1.26.1 | 只构建 reindex Job |

不要使用 `latest` 或 Alpha 插件。`deploy/connect/kafka-connect.yml` 同时固定下载 URL 和 SHA-512，防止上游制品漂移。

## 部署前置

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

实时 Sink 写入固定 alias，禁止直接写版本化索引名。该流程会自然排除旧索引中的孤儿文档；旧版本索引在观察期结束后再人工删除。全量扫描期间仍可能产生新 CDC 事件，因此正式切换前必须暂停 Sink、记录 lag、完成 reindex、恢复 Sink 并等待 lag 归零后再切 alias。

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

迁移前快照提交为：

```text
0f42db0 chore: snapshot before Elasticsearch sink migration
```

需要恢复旧 Go Consumer 时，从该提交创建分支，不要在当前分支执行 destructive reset：

```bash
git switch -c rollback/go-consumer 0f42db0
```
