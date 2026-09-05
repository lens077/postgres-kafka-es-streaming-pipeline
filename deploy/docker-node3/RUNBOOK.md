# 搜索 CDC 重建与灾备手顺

本文是 SSH alias `node3` 上搜索投影的操作入口。适用链路如下：

```text
products.spus / products.skus / products.sale_detail
  -> PostgreSQL trigger
  -> products.search_catalog
  -> Debezium PostgreSQL Source
  -> Kafka topic ecommerce_cdc.products.search_catalog
  -> Elasticsearch Sink
  -> alias ecommerce_catalog_products
```

PostgreSQL 是事实源。Kafka、Elasticsearch 和 `products.search_catalog` 都是可恢复投影组件。

本文不使用旧 NATS JetStream 的 ACK、NACK、`MaxDeliver` 或应用层发布簿记语义。当前进度由以下三组状态表示：

- PostgreSQL 到 Kafka：replication slot 和 Debezium source offset；Source 必须使用 `lsn.flush.mode=connector_and_driver`，避免低流量监控表钉住 WAL；
- Kafka 到 Elasticsearch：Sink consumer group offset 和 lag；
- Elasticsearch 对外读路径：稳定 alias 指向的唯一 write index。

## 1. 安全边界

执行任何恢复动作前，遵守以下限制：

1. 不执行 `docker compose down -v`。
2. 不删除 `cdc-connect-offsets` topic。
3. 不重置 source offset，除非已经证明 replication slot 丢失、WAL 位点不可用，或 source offset 本身丢失。
4. 不在 Sink 运行时切换 alias 或执行全量重建。
5. 不将 DLQ 消息直接写回原 topic。DLQ 是可选诊断出口，不是当前链路的消费游标；是否生成副本不能替代 task trace 与原 offset。
6. 不使用计数相同作为唯一恢复证据。恢复后还要检查 trigger 契约、mapping、alias、task 状态和 lag。
7. 重建失败时默认保持 Sink 为 `PAUSED`。只有确认 alias 和数据状态后才能恢复 Sink。

以下命令均在 node3 的部署目录中执行：

```bash
ssh node3
cd /home/docker/ecommerce-cdc
```

## 2. 先收集证据

先创建事故目录。不要先重启或删除 Connector。

```bash
incident="state/incident-$(date -u +%Y%m%dT%H%M%SZ)"
install -d -m 0700 "$incident"

curl -fsS http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status \
  >"$incident/source-status.json"
curl -fsS http://127.0.0.1:8083/connectors/ecommerce-postgres-source/config \
  >"$incident/source-config.json"
curl -fsS http://127.0.0.1:8083/connectors/ecommerce-postgres-source/offsets \
  >"$incident/source-offsets.json"
curl -fsS http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status \
  >"$incident/sink-status.json"
curl -fsS http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/offsets \
  >"$incident/sink-offsets.json"

docker compose logs --no-color --tail=500 connect \
  >"$incident/connect.log" 2>&1
```

记录 replication slot。`retained_bytes` 表示 PostgreSQL 仍需保留的 WAL；它不是 Kafka lag。

```bash
runuser -u postgres -- psql -X -d ecommerce -x -c "
SELECT slot_name,
       database,
       plugin,
       active,
       restart_lsn,
       confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS unconfirmed_bytes
FROM pg_replication_slots
WHERE slot_name = 'ecommerce_cdc';
" | tee "$incident/replication-slot.txt"
```

检查 Sink lag。该脚本要求配置中的 7 个 topic 各有 3 个 partition，且不会把缺失的 `search_catalog` topic 当成 lag 为零。

```bash
./wait-sink-lag.sh once | tee "$incident/sink-lag.txt"
```

`once` 返回非零时，脚本会打印 Connector 状态和 consumer group 明细。保存这些输出，不要只记录「失败」。

## 3. 健康态契约检查

逐文档检查不能在持续写入的数据集上得出确定结论。先从网关/调用方暂停商品写入，确认 Source/Sink 为 `RUNNING` 并执行 `./wait-sink-lag.sh wait`；然后在同一维护窗口执行：

```bash
CONSISTENCY_WINDOW_CONFIRMED=true ./verify-search-contract.sh
```

变量只是人工确认，不会暂停写流量。`reindex.sh` 持有 PostgreSQL 写屏障时会被脚本自动识别，不需要设置该变量。

脚本同时检查：

- `products.search_catalog` 的 10 个列名、SQL 类型和 `NOT NULL`；
- `spus`、`skus`、`sale_detail` 上的 3 个 trigger；
- `ecommerce_cdc` publication 的 7 张表；
- replication slot、Connect source offset 和 live Connector 配置；
- `search_catalog` topic 到 `ecommerce_catalog_products` alias 的 Sink 映射；
- fail-stop、tombstone、文档 `_id` 和 DLQ 配置；
- checked-in mapping、live mapping、唯一 write index；
- `products.search_catalog` 与三张源表重新计算结果的内容一致性；
- PG 与 alias 中全部 10 个字段的逐文档一致性（按 `id` 分页，包含孤儿和缺失文档）。

Connector 已停止或暂停、但仍需执行其余契约与内容检查时，可以执行：

```bash
CONSISTENCY_WINDOW_CONFIRMED=true \
ALLOW_NONRUNNING_CONNECTORS=true \
./verify-search-contract.sh
```

`ALLOW_NONRUNNING_CONNECTORS` 只放宽 task/slot active 状态检查；它不放宽 PostgreSQL、Connect REST API、Elasticsearch、alias 和逐文档内容契约。即使 Connector 已停，外部写入隔离也必须持续到检查结束。

## 4. 全量重建 PostgreSQL 投影与 Elasticsearch 索引

### 4.1 适用条件

以下情况只重建 Elasticsearch 索引：

- alias 或物理索引损坏；
- mapping 变更；
- Kafka retention 已不足以覆盖故障窗口；
- source offset 或 replication slot 被重置；
- 对账发现 ES 存在孤儿文档或内容不一致。

`products.search_catalog` 本身与三张源表不一致，或 trigger 聚合逻辑变更时，必须先重建 PostgreSQL 投影表，再重建 Elasticsearch 索引。

只需等待暂时性 ES 故障恢复、且 Kafka 仍保留完整 backlog 时，不要先做全量重建。按第 7 节恢复 Sink 即可。

### 4.2 只重建 Elasticsearch 搜索索引

```bash
REINDEX_SCOPE=search-catalog ./reindex.sh
```

`reindex.sh` 按以下顺序执行：

1. 确认 Source connector/task 为 `RUNNING`，确认 Sink 为 `RUNNING` 或记录其原始 `PAUSED` 状态。
2. 对本次所选 PostgreSQL 表获取 `SHARE` 锁，形成阻塞业务写入的重建屏障；默认 15 秒拿不到锁就失败。
3. 记录屏障 WAL LSN，等待 replication slot 的 `confirmed_flush_lsn` 和 Connect committed source offset 都越过它；如果 Sink 原本已暂停，临时恢复 Sink。
4. 在旧 alias 上等待 7 个 topic 的全部 partition 连续两次 lag 为 0；随后暂停 Sink，并再次确认 PostgreSQL 屏障仍在。
5. 创建唯一版本化索引 `ecommerce_catalog_products_v<UTC 时间>`，从静止的 `products.search_catalog` 全量写入。
6. 刷新目标索引，校验 mapping、计数，并对目标物理索引执行 PG↔ES 10 字段逐文档对账。
7. 以独占方式写入 `state/reindex-v<UTC 时间>.json`；同名状态文件已存在时停止，不覆盖回退点。
8. 原子切换 `ecommerce_catalog_products` alias，恢复 Sink，并再次等待完整 lag 为 0。
9. 在 PostgreSQL 写屏障仍有效时，复核 Source、trigger、Connector、mapping 与 alias 的 PG↔ES 逐文档契约。
10. Sink 原本为 `PAUSED` 时，将其恢复为 `PAUSED`；随后释放 PostgreSQL 写屏障。迁移脚本只有显式设置 `PRESERVE_INITIAL_SINK_STATE=false` 时，才让原本暂停的 Sink 保持 `RUNNING`。

从屏障建立到最终验收结束，所选表写入都会等待。该静止窗口让旧 alias、Kafka 已提交 offset 和新物理索引在同一边界收敛，避免把 bulk 写入与 Kafka external version 混作可比较版本。`REINDEX_LOCK_HOLD_TIMEOUT_SECONDS` 默认 7200 秒；超时会由 PostgreSQL 中止持锁事务，脚本随后的锁检查将停止切流。

正常模式要求旧 alias 可写，Sink 能先在旧 alias 上追平。如果 alias/backing index/mapping 损坏导致 Sink 无法 `RUNNING`，必须先在网关或调用方强制关闭搜索读取，再使用恢复模式：

```bash
SEARCH_READS_DISABLED=true \
REINDEX_RECOVERY_MODE=true \
REINDEX_SCOPE=search-catalog \
./reindex.sh
```

`SEARCH_READS_DISABLED=true` 只是人工确认，不会替代实际流量隔离。恢复模式保持 Sink 暂停，先在 PostgreSQL 写屏障下创建、校验新索引，再允许从缺失 alias 原子创建新 alias；随后恢复/重启失败 task，在新 alias 上重放到 lag 为 0 并逐文档验收。重放期间可能短暂经过旧状态，因此搜索读取必须持续关闭到脚本成功。失败时 Sink 返回 `PAUSED`，写屏障解除，搜索读取仍不得恢复。Sink 在执行前已经是 `PAUSED` 时，成功后默认仍恢复为 `PAUSED`；确认需要恢复服务时再显式 resume。若旧 alias 原本不存在，状态文件会把 before topology 记为 `null`；执行回退只会删除新 alias，不能恢复已丢失的旧视图。

需要同时重建 7 个 Elasticsearch 投影时，执行：

```bash
REINDEX_SCOPE=all ./reindex.sh
```

### 4.3 完整重建 `products.search_catalog` 和搜索索引

**前置条件**：已进入商品写入维护窗口，并确认 migration `00005_search_catalog.sql` 中的表、函数和三个 trigger 是期望版本。重建事务会持有 `spus`、`skus`、`sale_detail` 的 `SHARE` 锁，期间商品写入会等待；默认 15 秒拿不到锁或 3600 秒未完成就整体回滚。先按数据量演练，再调整两个超时。

执行一条受主机级 `flock` 保护的完整流程：

```bash
PRODUCT_WRITES_DISABLED=true \
LOCK_TIMEOUT_SECONDS=15 \
STATEMENT_TIMEOUT_SECONDS=3600 \
REBUILD_SEARCH_CATALOG=true \
REINDEX_SCOPE=search-catalog \
./reindex.sh
```

`PRODUCT_WRITES_DISABLED=true` 只是人工确认；脚本不能替代网关或调用方的实际写入隔离。`reindex.sh` 使用两个连续阶段。第一阶段调用 `rebuild-search-catalog.sh`：独立事务锁定三张源表和投影表，删除孤儿投影，通过权威 refresh 函数重算全部 SPU，完成内容对账后提交；不使用 `TRUNCATE`，失败时整体回滚。第二阶段重新获取覆盖三张源表与投影表的 ES 重建写屏障，等待 Source/Sink 在该屏障处追平，暂停 Sink，在静止窗口创建并验收新物理索引、切换 alias，再执行 `verify-search-contract.sh`。两个数据库事务之间不存在可转移的表锁，因此外部商品写入维护窗口必须覆盖完整命令；间隙内若仍有写入，trigger 会更新投影，第二阶段会在新边界重新等待并扫描。设置 `REBUILD_SEARCH_CATALOG=true` 时禁止同时设置 `RESUME_SINK_ON_FAILURE=true`。

**结果**：PG 投影与三张源表一致；alias 指向新物理索引；7 个 topic 的 21 个 partition 连续两次 lag 为零；PG 与 ES 的 10 个字段逐文档一致。Sink 的最终状态默认与执行前一致。

**停止条件**：PG 重建失败时，alias 未改变，Sink 保持执行前状态。第二阶段失败时，脚本尝试将 Sink 停在 `PAUSED`。修复 trigger、数据或目标索引问题前，不得继续 alias 切换；无法确认 Sink 已停止写入时，按下一节的 `CRITICAL` 分支处理。

### 4.4 失败处理

`reindex.sh` 默认设置 `RESUME_SINK_ON_FAILURE=false`。未完成时脚本保留现场，并尝试将 Sink 停在 `PAUSED`。如果输出 `CRITICAL` 且无法确认 `PAUSED`，立即停止后续步骤，先隔离 Sink 写入并核对 Connector 实际状态；不要假定暂停成功。

先检查当前 alias：

```bash
curl -fsS --netrc-file <(printf 'machine 127.0.0.1 login elastic password %s\n' "$(<secrets/elastic_password)") \
  http://127.0.0.1:9200/_alias/ecommerce_catalog_products
```

- alias 仍指向旧索引：脚本会回滚 PostgreSQL 写屏障，并默认保持 Sink 为 `PAUSED`；核对旧 alias 契约后再决定恢复。未切流的新索引只有在确认索引名包含本次唯一 suffix 后才可另行删除。
- alias 已指向新索引：不要盲目恢复 Sink。先修复失败原因，并完成 mapping、内容和 lag 检查；无法完成时按下一节回退 alias。

只有在 alias 未切换且旧拓扑已经核实时，才可显式选择失败后自动恢复 Sink：

```bash
RESUME_SINK_ON_FAILURE=true REINDEX_SCOPE=search-catalog ./reindex.sh
```

不要在灾备演练或 mapping 变更中使用该选项。

## 5. Alias 切换与回退

`scripts/switch-aliases.sh` 执行一次 Elasticsearch `_aliases` 请求。脚本只移除实际观察到的旧 backing index，不使用 `*_v*` 通配符；请求返回后再次验证每个 alias 只指向一个 `is_write_index=true` 的目标。

手工切换单个搜索 alias：

```bash
ES_URL=http://127.0.0.1:9200 \
ES_USERNAME=elastic \
ES_PASSWORD_FILE=secrets/elastic_password \
ES_INDEX_SUFFIX=_vYYYYMMDDhhmmss \
ES_ALIASES=ecommerce_catalog_products \
ALIAS_STATE_FILE=state/manual-alias-before.json \
scripts/switch-aliases.sh
```

`ES_INDEX_SUFFIX` 必须替换为已经创建并校验的索引 suffix。

如果切流后验证失败，先暂停 Sink，再从重建记录原子回退：

```bash
curl -fsS -X PUT \
  http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/pause
sink_quiesced=false
for _ in $(seq 1 30); do
  status=$(curl -fsS \
    http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status)
  if python3 - "$status" <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
assert status['connector']['state'] == 'PAUSED'
assert status.get('tasks')
assert all(task['state'] in {'PAUSED', 'FAILED'} for task in status['tasks'])
PY
  then
    sink_quiesced=true
    break
  fi
  sleep 2
done
[[ "$sink_quiesced" == true ]] || { echo 'Sink or one of its tasks can still write' >&2; exit 1; }

ES_URL=http://127.0.0.1:9200 \
ES_USERNAME=elastic \
ES_PASSWORD_FILE=secrets/elastic_password \
ALIAS_STATE_FILE=state/reindex-vYYYYMMDDhhmmss.json \
scripts/restore-aliases.sh
```

如果状态文件的 before topology 含 `null`，旧 alias 原本不存在。此时必须继续隔离搜索读取，并在命令前增加 `SEARCH_READS_DISABLED=true`；脚本只会删除新 alias。

回退脚本只恢复 alias 拓扑，不恢复 Sink，也不改 consumer group offset。旧索引在新 alias 生效期间没有接收写入；如果 Sink 已在新索引上推进 offset，直接恢复 Sink 会从当前 offset 继续，旧索引将永久缺少中间变更。

因此，alias 回退只用于先恢复已知可读的旧视图。修复或回退导致失败的 mapping/config 后，保持 Sink 为 `PAUSED`，从当前 PostgreSQL 状态再建一份新物理索引：

```bash
REINDEX_SCOPE=search-catalog ./reindex.sh
```

该流程会把 alias 从临时恢复的旧索引切到重新构建且逐文档验收通过的新索引，然后才恢复 Sink。除非有独立证据证明 Sink offset 自最初暂停后从未推进，否则不得在旧 alias 上直接恢复 Sink，也不得凭当前 lag 为零判断旧索引完整。

旧索引不能立即删除。至少保留到新 alias、增量追平和业务查询验证全部完成。

## 6. Debezium snapshot、offset 与 Connector 重启

### 6.1 状态矩阵

| Replication slot | Source offset | 动作 |
|---|---|---|
| 存在且 WAL 位点可用 | 存在 | 正常重启。不要重置 offset，不要重跑 snapshot |
| 不存在 | 存在 | offset 指向无法继续的 slot。执行第 6.3 节 |
| 存在 | 不存在 | 状态不完整。停止 Source、删除旧 slot，再执行第 6.3 节 |
| 不存在 | 不存在 | 首次启动或完全丢失。执行第 6.3 节 |
| 存在但 WAL 位点已不可用 | 存在 | 视同 slot 不可恢复。执行第 6.3 节 |

`snapshot.mode=initial` 只在没有已存 source offset 时执行 snapshot。仅重启 Connector 不会自动放弃旧 offset。

### 6.2 正常重启

Connector 配置、source offset 和 replication slot 均有效时，只重启失败组件：

```bash
curl -fsS -X POST \
  'http://127.0.0.1:8083/connectors/ecommerce-postgres-source/restart?includeTasks=true&onlyFailed=true'
curl -fsS -X POST \
  'http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/restart?includeTasks=true&onlyFailed=true'
```

如果整个 Connect worker 重启，Kafka Connect 从 `cdc-connect-offsets` 恢复 Source 位点，Sink 从 consumer group offset 恢复。不要因为 worker 重启而删除 Connector 或 offset。

### 6.3 slot 或 source offset 不可恢复

警告：以下过程会重新执行 Debezium initial snapshot。执行前必须完成第 2 节证据采集，确认 Kafka retention 能覆盖恢复窗口，并在网关或调用方实际隔离搜索读取。后续恢复模式重放期间会短暂经过旧状态；读取隔离必须持续到最终验收完成。

1. 暂停 Sink。

   ```bash
   curl -fsS -X PUT \
     http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/pause
   sink_quiesced=false
   for _ in $(seq 1 30); do
     sink_status=$(curl -fsS \
       http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status)
     if python3 - "$sink_status" <<'PY'
   import json
   import sys
   status = json.loads(sys.argv[1])
   assert status['connector']['state'] == 'PAUSED'
   assert status.get('tasks')
   assert all(task['state'] in {'PAUSED', 'FAILED'} for task in status['tasks'])
   PY
     then
       sink_quiesced=true
       break
     fi
     sleep 2
   done
   [[ "$sink_quiesced" == true ]] || { echo 'Sink or one of its tasks can still write' >&2; exit 1; }
   ```

2. 停止 Source。只有 `STOPPED` 状态允许使用 Connect offset 管理 API。

   ```bash
   curl -fsS -X PUT \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/stop
   source_stopped=false
   for _ in $(seq 1 30); do
     source_status=$(curl -fsS \
       http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status)
     if python3 - "$source_status" <<'PY'
   import json
   import sys
   status = json.loads(sys.argv[1])
   assert status['connector']['state'] == 'STOPPED'
   assert not status.get('tasks') or all(task['state'] == 'STOPPED' for task in status['tasks'])
   PY
     then
       source_stopped=true
       break
     fi
     sleep 2
   done
   [[ "$source_stopped" == true ]] || { echo 'Source or one of its tasks did not become STOPPED' >&2; exit 1; }
   ```

3. 先删除 Source offset，并确认 offset 已清空、Source 仍为 `STOPPED`、Sink 仍为 `PAUSED`。如果本步失败，slot 仍保留 WAL，可以先排查 Connect，而不会提前破坏续传点。

   ```bash
   curl -fsS -X DELETE \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/offsets
   offsets=$(curl -fsS \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/offsets)
   python3 - "$offsets" <<'PY'
   import json
   import sys
   assert json.loads(sys.argv[1]).get('offsets') == []
   PY
   source_status=$(curl -fsS \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status)
   sink_status=$(curl -fsS \
     http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status)
   python3 - "$source_status" "$sink_status" <<'PY'
   import json
   import sys
   source, sink = map(json.loads, sys.argv[1:])
   assert source['connector']['state'] == 'STOPPED'
   assert not source.get('tasks') or all(task['state'] == 'STOPPED' for task in source['tasks'])
   assert sink['connector']['state'] == 'PAUSED'
   assert sink.get('tasks')
   assert all(task['state'] in {'PAUSED', 'FAILED'} for task in sink['tasks'])
   PY
   ```

4. 再删除不可恢复的 inactive slot。slot 不存在时，本步无操作；slot 仍为 active 时立即停止，不要强制删除。删除 offset 后、slot 删除前如果本步失败，保持两个 Connector 的状态不变并排查，不得恢复 Source。

   ```bash
   runuser -u postgres -- psql -X -v ON_ERROR_STOP=1 -d ecommerce <<'SQL'
   DO $slot$
   DECLARE
     slot_active boolean;
   BEGIN
     SELECT active INTO slot_active
     FROM pg_replication_slots
     WHERE slot_name = 'ecommerce_cdc';

     IF FOUND AND slot_active THEN
       RAISE EXCEPTION 'replication slot ecommerce_cdc is still active';
     ELSIF FOUND THEN
       PERFORM pg_drop_replication_slot('ecommerce_cdc');
     END IF;
   END
   $slot$;
   SQL
   ```

5. Source 仍为 `STOPPED`、Sink 仍为 `PAUSED` 时，完整重建 PG 策展投影。这样 initial snapshot 捕获的是已经对账的当前态。

   ```bash
   LOCK_TIMEOUT_SECONDS=15 ./rebuild-search-catalog.sh
   ```

6. 恢复 Source。Debezium 创建 slot，并因不存在 source offset 而执行 initial snapshot。

   ```bash
   curl -fsS -X PUT \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/resume
   ```

7. 确认 Source task 为 `RUNNING`、slot 为 active，并在 Connect 日志中确认 snapshot 完成。不要只检查容器 health。

   ```bash
   curl -fsS \
     http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status
   docker compose logs --tail=500 connect
   runuser -u postgres -- psql -X -d ecommerce -x -c "
   SELECT slot_name, active, restart_lsn, confirmed_flush_lsn
   FROM pg_replication_slots
   WHERE slot_name = 'ecommerce_cdc';
   "
   ```

8. 保持 Sink 暂停，使用恢复模式先创建并切换新搜索索引，再在新 alias 上消费 snapshot/backlog。

   ```bash
   SEARCH_READS_DISABLED=true \
   REINDEX_RECOVERY_MODE=true \
   REINDEX_SCOPE=search-catalog \
   PRESERVE_INITIAL_SINK_STATE=false \
   ./reindex.sh
   ```

重置 source offset 后，snapshot 会重新发送当前行，但不会为已经不在 PostgreSQL 中的旧 ES 文档生成 tombstone。因此，fresh physical index + alias 切换必须发生在 Sink 重放之前，不是可选优化。该步骤显式设置 `PRESERVE_INITIAL_SINK_STATE=false`，成功后 Sink 为 `RUNNING`；失败时脚本尝试将 Sink 停在 `PAUSED`，不得恢复搜索读取。

## 7. PostgreSQL 已更新、Elasticsearch 暂时不可用

按两段 backlog 分别判断。

### 7.1 PostgreSQL 到 Kafka

检查 Source task 和 replication slot：

```bash
curl -fsS \
  http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status

runuser -u postgres -- psql -X -d ecommerce -x -c "
SELECT active,
       restart_lsn,
       confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS unconfirmed_bytes
FROM pg_replication_slots
WHERE slot_name = 'ecommerce_cdc';
"
```

- Source 为 `RUNNING`、slot active、WAL 保留量稳定：PG 变更通常已经进入 Kafka。
- Source 非 `RUNNING` 或 WAL 保留量持续增加：积压仍在 PG/WAL 侧。Kafka Sink lag 可能仍为 0，不能据此判断链路健康。

### 7.2 Kafka 到 Elasticsearch

检查 Sink task 和完整 partition lag：

```bash
curl -fsS \
  http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status
./wait-sink-lag.sh once
```

- lag 大于 0：记录仍在 Kafka，等待 Sink 恢复。
- task 为 `FAILED`：查看 `trace` 和 Connect 日志。原记录仍停在原 topic 的未提交 offset。
- lag 为 0 但 ES 内容不一致：不要继续重启。运行第 3 节契约检查；必要时执行全量重建。

### 7.3 恢复

1. 恢复 Elasticsearch，并确认 alias、唯一 write index 和 mapping 完整。目标缺失或损坏时保持 Sink 为 `PAUSED`/`FAILED`，先隔离搜索读取，再走第 4.2 节 `REINDEX_RECOVERY_MODE=true`；只有既有目标契约完整时才继续增量恢复。
2. 只重启失败的 Sink task。

   ```bash
   curl -fsS -X POST \
     'http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/restart?includeTasks=true&onlyFailed=true'
   ```

3. 等待全部 21 个 partition 连续两次 lag 为 0。

   ```bash
   ./wait-sink-lag.sh wait
   ```

4. 按第 3 节隔离商品写入，再执行确定性的逐文档契约检查。

   ```bash
   CONSISTENCY_WINDOW_CONFIRMED=true ./verify-search-contract.sh
   ```

如果 consumer offset 已超出 Kafka retention，停止增量恢复并全量重建。如果目标 alias/物理索引已经丢失，保持搜索读取隔离，改走第 4.2 节恢复模式。

## 8. Sink 写失败、DLQ 与重放

`extractKey` 从 Kafka key 取 `id`，`key.ignore=false` 将该 key 作为 Elasticsearch `_id`。Confluent Sink 同时使用 Kafka topic-partition-offset 作为 external version，旧 offset 的迟到记录不能覆盖新状态；不需要额外的 version 配置。

当前 Sink 使用以下失败语义：

```text
behavior.on.malformed.documents=fail
errors.tolerance=none
errors.deadletterqueue.topic.name=ecommerce_cdc.elasticsearch.dlq
errors.log.include.messages=false
```

`behavior.on.malformed.documents=fail` 与 `errors.tolerance=none` 的硬保证是 task 进入 `FAILED`，原 topic 的失败 offset 不前进。task trace 与原 topic/partition/offset 是恢复真相源。DLQ 已配置为诊断出口，但不同失败阶段是否生成 DLQ 副本取决于固定版本 Connector 的 reporter 路径；在 node3 完成 malformed fault injection 前，不把「一定写入 DLQ」作为恢复前提。DLQ 为空不表示记录成功，DLQ 中存在副本也不表示记录已经成功投影。

### 8.1 定位失败记录

先保存 task trace：

```bash
curl -fsS \
  http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status \
  | tee "$incident/sink-failed-status.json"
```

检查 DLQ end offset；没有新增记录时继续以 task trace 和原 offset 排障：

```bash
runuser -u kafka -- env KAFKA_HEAP_OPTS='-Xms128m -Xmx256m' \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server 10.10.21.172:9092 \
  --command-config /etc/kafka/admin.properties \
  --topic ecommerce_cdc.elasticsearch.dlq
```

按需读取少量诊断记录：

```bash
runuser -u kafka -- env KAFKA_HEAP_OPTS='-Xms128m -Xmx256m' \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 10.10.21.172:9092 \
  --consumer.config /etc/kafka/admin.properties \
  --topic ecommerce_cdc.elasticsearch.dlq \
  --from-beginning \
  --max-messages 20 \
  --property print.key=true \
  --property print.headers=true
```

DLQ payload 可能包含业务数据。不要把原始输出粘贴到公开 issue 或聊天记录。

### 8.2 重放

常规重放不消费 DLQ，也不手工修改 Sink offset：

1. 根据 task trace 定位原 topic、partition、offset 与 ES 错误；DLQ 存在对应副本时，用 header 交叉核对。
2. 修复 mapping、Connector 转换配置，或修复产生非法投影行的 trigger/数据。
3. 确认修复也能处理原 topic 中的旧失败记录。
4. 重启失败的 Sink task。

   ```bash
   curl -fsS -X POST \
     'http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/restart?includeTasks=true&onlyFailed=true'
   ```

5. Sink 从未提交的原 offset 自动重放。等待 lag 为 0；然后按第 3 节隔离商品写入，再执行逐文档契约检查。

   ```bash
   ./wait-sink-lag.sh wait
   CONSISTENCY_WINDOW_CONFIRMED=true ./verify-search-contract.sh
   ```

只有在原记录永远无法被当前契约接受时，才评估跳过 offset。跳过会丢失有序历史，必须先保留事故证据，并在跳过后全量重建 `products.search_catalog`。本文不提供无审计的 offset 跳过命令。

## 9. 验收清单

每次重建、offset 恢复或 Sink 故障恢复后，先按第 3 节隔离商品写入，再完成以下检查：

```bash
./wait-sink-lag.sh wait
CONSISTENCY_WINDOW_CONFIRMED=true ./verify-search-contract.sh
./test.sh
./wait-sink-lag.sh wait
CONSISTENCY_WINDOW_CONFIRMED=true ./verify-search-contract.sh
```

`test.sh` 会执行受控的 `sale_detail` 写入并在退出前删除测试行；外部商品写入隔离必须持续到第二次契约检查完成。

验收结果必须同时满足：

- Source、Sink connector 和 task 均为 `RUNNING`；
- replication slot 存在且 active；
- 7 个 topic 的 21 个 partition 连续两次 lag 为 0；
- `ecommerce_catalog_products` 只有一个 write index；
- live mapping 与 10 字段契约一致；
- trigger 重算结果与 `products.search_catalog` 内容一致；
- `test.sh` 的 insert、update、delete、重启恢复验收通过；
- Connect Ready 后的日志没有新的 `ERROR` 或 `FATAL`。

计数相同、容器 healthy 或 Connector `RUNNING` 中任意一项单独成立，都不能判定恢复完成。

## 10. 上游语义依据

- Apache Kafka Connect REST API：Connector 必须处于 `STOPPED`，才能重置或修改 offset；`resume` 可以恢复 paused 或 stopped Connector。
- Debezium PostgreSQL Connector：`snapshot.mode=initial` 仅在没有已存 offset 时执行初始快照；正常重启从已存 LSN 继续。
- Confluent Elasticsearch Sink：`behavior.on.malformed.documents=fail` 会让 task 失败，且 offset 不越过失败记录；恢复后从原 topic 重试。

官方文档：

- <https://kafka.apache.org/43/kafka-connect/user-guide/>
- <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>
- <https://docs.confluent.io/kafka-connectors/elasticsearch/current/configuration_options.html>
- <https://docs.confluent.io/kafka-connectors/elasticsearch/current/overview.html>

## 11. 告警：只看三类真相，不看容器健康

三次事故（2026-09-01 / 09-03 / 09-04）形态相同：`cdc-connect` 容器 healthy、connector 级 RUNNING，task 级 FAILED，复制槽已被 Patroni 删除。因此告警只盯以下三类信号，安装与规则见 `monitoring/`：

| 信号 | 来源 | 规则 |
|---|---|---|
| Connect task 状态（按 task） | `cdc-connect-exporter`（systemd，127.0.0.1:9405，实时拉 REST `/connectors?expand=status`；目标文件接入 Pigsty `kafka` job file_sd） | `CdcConnectUnreachable`（2m）、`CdcConnectMetricsAbsent`（5m）、`CdcConnectorTaskNotRunning`（2m，critical）、`CdcConnectorHasNoTask`（5m） |
| PostgreSQL 复制槽 `ecommerce_cdc` | Pigsty pg_exporter `pg_slot_*` | `CdcReplicationSlotMissing`（absent 2m）、`CdcReplicationSlotInactive`（5m）、`CdcSlotWalRetentionHigh`（>2GiB 15m）/`Critical`（>8GiB 5m，作废线 12GB）、`CdcSlotInvalidated` |
| Sink 消费积压 | kafka_exporter `kafka_consumergroup_lag{consumergroup="connect-ecommerce-elasticsearch-sink"}` | `CdcSinkLagStuck`（>0 持续 10m）、`CdcSinkLagCritical`（30m）、`CdcSinkLagMetricAbsent`（10m） |

### 11.1 安装 / 更新

```bash
# node3, root；幂等。deploy.sh 会把 monitoring/ 一并 rsync 到 /home/docker/ecommerce-cdc/
bash /home/docker/ecommerce-cdc/monitoring/install-monitoring.sh
```

脚本会：安装并启动 `cdc-connect-exporter.service`，校验 `cdc_connect_up 1`；写入 `/infra/targets/kafka/cdc-connect.yml`（VictoriaMetrics file_sd 自动重读）；`vmalert -dryRun` 后写入 `/infra/rules/ecommerce-cdc.yml` 并热加载；确认 vmalert 已加载 `ecommerce-cdc` 组。

### 11.2 触发测试（2026-09-06 实测）

暂停 Source 后 `cdc_connect_task_running{connector="ecommerce-postgres-source"}` 立即为 0；约 3 分钟（`for: 2m` + 抓取/评估间隔）后 `CdcConnectorTaskNotRunning` 进入 firing 并到达 Alertmanager；`resume` 后 1 分钟内解除。node3 有序重启期间 Connect 中断 <2 分钟，`CdcConnectUnreachable` 按设计未触发。

### 11.3 复制槽为什么会丢

Patroni 4.x 在重新加载槽列表时（进程启动、PG 重启）删除未在 DCS `slots:` 声明的逻辑槽（日志 `Trying to drop unknown replication slot 'ecommerce_cdc'`）。已于 2026-09-06 声明为永久逻辑槽：

```bash
patronictl -c /etc/patroni/patroni.yml edit-config --force \
  -s "slots.ecommerce_cdc.type=logical" \
  -s "slots.ecommerce_cdc.database=ecommerce" \
  -s "slots.ecommerce_cdc.plugin=pgoutput"
```

声明后 Patroni 不再删槽，且槽缺失时会自建（inactive，等 Debezium 接管）。重装 Pigsty 或重建 DCS 后必须复核 `patronictl show-config | grep -A4 '^slots:'`；`CdcReplicationSlotMissing` 是这条声明丢失的兜底。
