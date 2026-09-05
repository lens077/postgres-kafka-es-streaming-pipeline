# node3 Docker CDC 部署

本目录包含 SSH alias `node3` 的完整 Docker 部署、全量重建、灾备、回档和 CDC 验收文件。目标不是 Kubernetes `node103`，也不代表 101-103 集群已经部署该链路。

当前运行组件：

| 组件 | 固定版本 |
|---|---|
| Elasticsearch | `9.4.5` |
| analysis-ik | `9.4.5` |
| Debezium Kafka Connect | `3.6.1.Final` |
| Elasticsearch Sink | PR #940 提交 `bf11247a67aceccc21abc0ab949095a25d9733b6`，POM 版本 `15.2.0-SNAPSHOT` |
| Kafka broker | 宿主机现有 `4.3.1` |
| PostgreSQL | 宿主机现有 `18.6` |

Elasticsearch Sink 尚未发布正式支持 Elasticsearch 9 的稳定版本。当前部署固定 PR #940 的提交和源码 SHA-512，不能将其表述为稳定版或已发布的 16.0。稳定版 Sink `15.1.3` 仅保留在 ES8 回档路径中。

node3 受内存限制不部署 Kibana。Kibana 不参与 CDC、全量重建或回档。

## 目录内容

| 文件 | 用途 |
|---|---|
| `compose.yml` | ES9 + IK、Connect 和独立 reindex Job |
| `Dockerfile.elasticsearch` | 构建 Elasticsearch 9.4.5，并校验、安装 analysis-ik 9.4.5 |
| `Dockerfile.connect` | 从固定 PR #940 源码构建未发布 Sink |
| `index-mappings.json` | 七张业务表的 `dynamic=strict` mapping 与 IK analyzer |
| `install.sh` | 远端安装、ES8 -> ES9 迁移和失败自动回档 |
| `configure.sh` | 验证 ES/IK/Sink 版本，创建模板、alias 和最小权限用户 |
| `rebuild-search-catalog.sh` | 在一个锁定事务内从 `spus`/`skus`/`sale_detail` 完整重算 PG 策展投影 |
| `reindex.sh` | 建立 PG 写屏障、让 Source/Sink 越过边界、暂停 Sink、全量重建 ES、切换 alias 并复验 |
| `wait-sink-lag.sh` | 检查七个 Sink topic 的完整 partition lag，并拒绝缺 topic 的假归零 |
| `verify-search-contract.sh` | 核对 trigger、投影表、publication、Connector、mapping 与 alias 契约 |
| `rollback-es8.sh` | 使用保留数据卷恢复 ES 8.19.20 + Sink 15.1.3 |
| `test.sh` | IK、mapping、计数、CRUD、删除、重启和 Kafka offset/lag 验收 |
| `scripts/switch-aliases.sh` / `scripts/restore-aliases.sh` | 保存 alias 旧拓扑，执行原子切换或状态文件回退 |
| `monitoring/` | CDC 链告警：`cdc-connect-exporter`（Connect REST task 状态 → Prometheus）、VM 抓取目标、vmalert 规则 `ecommerce-cdc.yml` 与幂等安装脚本 `install-monitoring.sh`（RUNBOOK §11） |
| `RUNBOOK.md` | `search_catalog` 全量重建、offset 恢复、积压、fail-stop/原 offset 重放、alias 回退与告警手顺 |
| `VALIDATION.md` | 旧六表 live 实测、新七表本地门禁和待授权 fault injection 的分层记录 |

## 安全边界

- Elasticsearch 与 Kafka Connect 只绑定 `127.0.0.1`。
- Kafka Connect 使用独立 SCRAM 用户 `cdc-connect` 和前缀 ACL。
- Kafka 连接使用宿主机现有 `SASL_SSL` listener，并校验现有 CA 与 broker IP SAN。
- Debezium 和 reindex Job 使用现有 `replicator` 角色；脚本只授予七张目标表的 `SELECT` 权限。
- Elasticsearch Sink 使用独立用户 `cdc_sink`；reindex Job 使用独立用户 `cdc_reindex`。
- Connect 和 reindex 容器只挂载各自需要的凭据文件，不挂载整个 Secret 目录。
- 运行时凭据只保存在 `/home/docker/ecommerce-cdc/secrets/`，该目录被 Git 忽略。
- Docker build context 通过 `.dockerignore` 排除凭据和运行时文件。
- ES8 与 ES9 使用不同数据卷。任何脚本都不得执行 `docker compose down -v`。

## 数据卷

| 用途 | 数据卷 |
|---|---|
| 当前 ES9 | `ecommerce-cdc-elasticsearch-data-v9` |
| ES8 回档 | `ecommerce-cdc-elasticsearch-data` |

警告：不要删除以上任一数据卷。`rollback-es8.sh` 和重新升级操作只切换所使用的数据卷，不删除另一份数据。

## 部署前置

首次部署前，在 node3 创建应用数据库测试凭据。该凭据只供 `test.sh` 写入并清理验收行，不要写入仓库：

```bash
ssh node3 'install -d -m 0750 /home/docker/ecommerce-cdc/secrets && \
  umask 077 && printf "username=app\\npassword=%s\\n" "<APP_DB_PASSWORD>" \
  > /home/docker/ecommerce-cdc/secrets/app.properties'
```

确认以下条件：

1. SSH alias `node3` 可用。
2. node3 上的 Docker Compose、Kafka CLI 和 PostgreSQL 管理命令可用。
3. Kafka `SASL_SSL` listener、CA 和 `/etc/kafka/admin.properties` 可用。
4. PostgreSQL `wal_level=logical`。
5. 不存在占用 `127.0.0.1:8083` 或 `127.0.0.1:9200` 的非受管进程。

## 部署

从仓库根目录执行：

```bash
./deploy/docker-node3/deploy.sh
```

`deploy.sh` 将本目录、reindex Go 源码和 alias 切换/回退脚本同步到 `/home/docker/ecommerce-cdc/`。SSH 使用 keepalive，避免首次 Maven 依赖下载时连接空闲断开。

如果脚本检测到正在运行的 Elasticsearch 8，先在网关或调用方实际隔离搜索读取，再执行 `SEARCH_READS_DISABLED=true ./deploy/docker-node3/deploy.sh`。变量只是人工确认，不会替代流量隔离；没有该确认时脚本拒绝替换 ES8。迁移顺序如下：

1. 构建 ES9 + IK、PR #940 Sink 和独立 reindex 镜像。构建失败时不切换运行容器。
2. 暂停 Sink，确认 Connector 和全部 task 为 `PAUSED`，保存 Sink offset 与 21 个 partition 的 lag 证据。
3. 使用独立 ES9 数据卷启动 Elasticsearch 9.4.5。
4. 验证所有 ES 节点加载 `analysis-ik`，并验证 Sink 版本为 `15.2.0-SNAPSHOT`。
5. 创建七份严格 mapping、版本化初始索引、写 alias 和最小权限用户。
6. 保持 Debezium Source 为 `RUNNING`，由 `reindex.sh` 建立 PostgreSQL 写屏障并在静止边界运行 reindex Job。
7. 核对 PostgreSQL 与目标索引计数/内容，原子切换七个 alias。
8. 恢复 Sink，等待 21 个 topic partition 连续两次 lag 为零，再次执行契约检查，最后解除写屏障和搜索读取隔离。

迁移过程中任一步失败时，`install.sh` 使用保留的 ES8 数据卷和稳定版 Sink 自动回档；回档不会直接信任旧数据卷，而会在搜索读取隔离下对七个 alias 执行恢复模式全量重建。自动回档失败时保持 Sink 为 `PAUSED`，不得恢复搜索读取。

## 独立全量重建

实时 Sink 和全量重建必须分开执行。不要让 Sink 与 reindex Job 同时写入新版本索引。

只重建 Elasticsearch 搜索策展索引：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && REINDEX_SCOPE=search-catalog ./reindex.sh'
```

正常模式要求旧 alias 与 Sink 仍能追平。alias/backing index/mapping 损坏时，先实际隔离搜索读取，再按 [`RUNBOOK.md`](RUNBOOK.md) §4.2 设置 `SEARCH_READS_DISABLED=true REINDEX_RECOVERY_MODE=true`；确认变量本身不会关闭流量。

如果 `products.search_catalog` 表本身与三张源表不一致，不要只重建 ES。先进入商品写入维护窗口，再按 [`RUNBOOK.md`](RUNBOOK.md) §4.3 执行 `PRODUCT_WRITES_DISABLED=true REBUILD_SEARCH_CATALOG=true REINDEX_SCOPE=search-catalog ./reindex.sh`。脚本先在独立事务内锁定源表并完整重算 PG 投影；该事务提交后，再建立 ES 重建写屏障、让 Sink 在旧 alias 上追平并暂停，然后创建新物理索引和切换 alias。外部维护窗口必须覆盖两个数据库事务之间的交接。

同时重建七张 CDC 表的 Elasticsearch 索引：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && REINDEX_SCOPE=all ./reindex.sh'
```

`reindex.sh` 使用主机级 `flock` 防止并发重建。失败时默认保持 Sink 为 `PAUSED`；只有进入 alias 切换阶段后，才会以独占方式创建并保留切换前的状态文件。完整顺序、offset 恢复、fail-stop/原 offset 重放与 alias 回退见 [`RUNBOOK.md`](RUNBOOK.md)。

```text
确认 Source/Sink RUNNING 或记录 Sink 原 PAUSED 状态
  -> 对所选 PostgreSQL 表建立 SHARE 写屏障
  -> 等待 Source slot 与 committed offset 越过屏障，并让旧 alias 的 Sink lag 归零
  -> 暂停 Sink
  -> 创建唯一版本化索引
  -> 在写屏障下全量扫描 PostgreSQL 投影表
  -> 校验目标 mapping、计数和 PG↔目标索引逐文档内容
  -> 原子切换 alias
  -> 恢复 Sink 并再次等待完整 lag 归零
  -> 在写屏障下复核 Source、trigger、Connector、mapping 和 PG↔ES 文档
  -> 释放 PostgreSQL 写屏障
```

重建从 PostgreSQL 写屏障开始到最终验收结束都会阻塞所选表写入。脚本先让 Source 越过屏障、让旧 alias 的 Sink lag 归零，再暂停 Sink；因此新物理索引与 Kafka 已提交边界代表同一份静止数据，不依赖跨索引的 external version 比较。

## CDC 验收

部署完成后执行：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && ./test.sh'
```

验收覆盖：

- Elasticsearch 版本为 `9.4.5`；
- 所有 ES 节点加载 `analysis-ik`；
- `ik_smart` 分词结果符合预期；
- SPU mapping 为 `dynamic=strict`，并绑定 `ik_max_word` 与 `ik_smart`；
- 七张表与七个 alias 的计数收敛；
- bigint 主键保持精确，PostgreSQL `DATE` 使用 epoch day；
- INSERT、UPDATE、快速连续 UPDATE 和 DELETE 的最终状态正确；
- Connect 停机期间提交的事务在重启后从 replication slot 和 Kafka offset 恢复；
- Source、Sink task 均为 `RUNNING`；
- Sink consumer group 的 21 个 partition 连续两次 lag 为 0；
- `verify-search-contract.sh` 的 trigger、投影表、Connector、mapping 与 alias 契约检查通过。

测试会短暂停止一次 Connect，并使用 `products.sale_detail` 的保留大整数 ID。脚本退出时恢复 Connect 并删除测试行。Connector 显示 `RUNNING` 不能替代真实写入验收；稳定版 15.1.3 在 ES9 上曾显示 `RUNNING`，实际 bulk 请求仍因 `compatible-with=7` 被拒绝。

完整实测记录见 `VALIDATION.md`。

## ES8 回档

需要恢复 ES8 时，先实际隔离搜索读取，再执行：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && SEARCH_READS_DISABLED=true ./rollback-es8.sh'
```

回档脚本执行以下检查：

1. 确认稳定版 Sink 插件为 `15.1.3`、ES8 数据卷存在，且搜索读取隔离已经由操作方确认。
2. 暂停 Sink connector，确认 task 均为 `PAUSED` 或 `FAILED` 且没有 task 继续写入，保存 Sink offset 与 21 个 partition 的 lag 证据。
3. 恢复 ES 8.19.20 与稳定版 Connect 镜像，确认 Source 为 `RUNNING`、Sink 仍为 `PAUSED`。
4. 不把旧 ES8 数据卷当作当前镜像；设置 `ES_API_COMPATIBILITY_MAJOR=8`，再调用 `REINDEX_RECOVERY_MODE=true REINDEX_SCOPE=all`，用 ES8 media type 在 PostgreSQL 写屏障下为七个 alias 创建新物理索引。
5. 恢复 Sink，等待 7 个 topic 的 21 个 partition lag 稳定为零，并完成搜索逐文档契约检查。
6. 保留 ES9 数据卷，不执行清理；全部验收通过后，才能由操作方恢复搜索读取。

ES8 数据卷只提供可启动的回档运行时，不提供 ES9 运行期间的数据连续性。脚本因此强制全量重建，而不是只比较旧卷计数。回档失败时 Sink 保持或返回 `PAUSED`；不得用当前 lag 为零推断旧数据卷完整。

## 运维检查

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose ps'
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose logs --tail=200 connect'
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose logs --tail=200 elasticsearch'
ssh node3 'curl -fsS http://127.0.0.1:8083/connectors'
```

停止当前 Compose 容器但保留数据：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose down'
```

禁止执行：

```bash
docker compose down -v
```

`-v` 会删除 Compose 使用的数据卷，破坏回档能力。
