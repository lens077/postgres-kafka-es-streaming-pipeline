#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
command -v flock >/dev/null || { echo "missing command: flock" >&2; exit 1; }
exec 9>/run/lock/ecommerce-cdc-reindex.lock
flock -n 9 || { echo "another reindex is already running" >&2; exit 1; }
es_url=http://127.0.0.1:9200
connect_url=http://127.0.0.1:8083
sink_name=ecommerce-elasticsearch-sink
suffix=${1:-${ES_INDEX_SUFFIX:-_v$(date -u +%Y%m%d%H%M%S)}}
resume_on_failure=${RESUME_SINK_ON_FAILURE:-true}

[[ "$suffix" =~ ^_v[0-9]{8,14}$ ]] || {
  echo "reindex suffix must match _vYYYYMMDD or _vYYYYMMDDhhmmss" >&2
  exit 1
}
[[ "$resume_on_failure" == true || "$resume_on_failure" == false ]] || {
  echo "RESUME_SINK_ON_FAILURE must be true or false" >&2
  exit 1
}
for file in secrets/elastic_password scripts/switch-aliases.sh; do
  [[ -s "$file" ]] || { echo "missing required file: $file" >&2; exit 1; }
done

es_netrc=$(mktemp)
printf 'machine 127.0.0.1 login elastic password %s\n' "$(<secrets/elastic_password)" >"$es_netrc"
alias_switched=false
completed=false

connector_state() {
  curl -fsS "$connect_url/connectors/$sink_name/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["connector"]["state"])' 2>/dev/null || true
}

wait_connector_state() {
  local expected=$1
  for _ in $(seq 1 90); do
    status=$(curl -fsS "$connect_url/connectors/$sink_name/status" 2>/dev/null || true)
    if python3 - "$status" "$expected" >/dev/null 2>&1 <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
expected = sys.argv[2]
assert status['connector']['state'] == expected
if expected == 'RUNNING':
    assert status['tasks'] and all(task['state'] == expected for task in status['tasks'])
PY
    then
      return 0
    fi
    sleep 2
  done
  return 1
}

wait_connector_running() {
  local name=$1 status
  for _ in $(seq 1 90); do
    status=$(curl -fsS "$connect_url/connectors/$name/status" 2>/dev/null || true)
    if python3 - "$status" >/dev/null 2>&1 <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
assert status['connector']['state'] == 'RUNNING'
assert status['tasks'] and all(task['state'] == 'RUNNING' for task in status['tasks'])
PY
    then
      return 0
    fi
    sleep 2
  done
  return 1
}

cleanup() {
  local rc=$?
  trap - EXIT
  rm -f "$es_netrc"
  if [[ "$completed" != true && "$resume_on_failure" == true ]]; then
    curl -fsS -X PUT "$connect_url/connectors/$sink_name/resume" >/dev/null 2>&1 || true
  fi
  if [[ "$completed" != true ]]; then
    if [[ "$alias_switched" == true ]]; then
      echo "reindex failed after alias switch; inspect aliases before retrying" >&2
    elif [[ "$resume_on_failure" == false ]]; then
      echo "reindex failed; sink remains paused for safe migration recovery" >&2
    fi
  fi
  exit "$rc"
}
trap cleanup EXIT

wait_connector_running ecommerce-postgres-source || {
  echo "source connector is not RUNNING; refusing an unsafe reindex" >&2
  exit 1
}
if [[ "$(connector_state)" != PAUSED ]]; then
  curl -fsS -X PUT "$connect_url/connectors/$sink_name/pause" >/dev/null
fi
wait_connector_state PAUSED || { echo "sink connector did not become PAUSED" >&2; exit 1; }

aliases=(
  ecommerce_orders_order_main
  ecommerce_orders_order_item
  ecommerce_orders_order_log
  ecommerce_products_skus
  ecommerce_products_spus
  ecommerce_products_sale_detail
  ecommerce_catalog_products
)
tables=(
  orders.order_main
  orders.order_item
  orders.order_log
  products.skus
  products.spus
  products.sale_detail
  products.search_catalog
)

for alias in "${aliases[@]}"; do
  target="${alias}${suffix}"
  code=$(curl -sS --netrc-file "$es_netrc" -o /dev/null -w '%{http_code}' "$es_url/$target")
  if [[ "$code" != 404 ]]; then
    echo "refusing to reuse target index $target (HTTP $code)" >&2
    exit 1
  fi
  curl -fsS --netrc-file "$es_netrc" -X PUT "$es_url/$target" >/dev/null
done

docker compose --profile tools run --rm \
  -e "ES_INDEX_SUFFIX=$suffix" reindex

for alias in "${aliases[@]}"; do
  curl -fsS --netrc-file "$es_netrc" -X POST "$es_url/${alias}${suffix}/_refresh" >/dev/null
done

for i in "${!aliases[@]}"; do
  pg_count=$(runuser -u postgres -- psql -X -d ecommerce -Atqc "SELECT count(*) FROM ${tables[$i]}")
  es_count=$(curl -fsS --netrc-file "$es_netrc" "$es_url/${aliases[$i]}${suffix}/_count" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
  if [[ "$pg_count" != "$es_count" ]]; then
    echo "count mismatch before alias switch for ${tables[$i]}: PostgreSQL=$pg_count Elasticsearch=$es_count" >&2
    exit 1
  fi
done

wait_connector_running ecommerce-postgres-source || {
  echo "source connector stopped during reindex; refusing alias switch" >&2
  exit 1
}
ES_URL=$es_url ES_USERNAME=elastic ES_PASSWORD_FILE=secrets/elastic_password \
  ES_INDEX_SUFFIX=$suffix ALLOW_EMPTY_INDEXES=true scripts/switch-aliases.sh
alias_switched=true

curl -fsS -X PUT "$connect_url/connectors/$sink_name/resume" >/dev/null
wait_connector_state RUNNING || { echo "sink connector did not resume" >&2; exit 1; }

sink_caught_up=false
for _ in $(seq 1 90); do
  lag=$(/opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server 10.10.21.172:9092 \
    --command-config /etc/kafka/admin.properties \
    --group connect-ecommerce-elasticsearch-sink --describe 2>/dev/null || true)
  if awk '
    NR > 1 && $2 ~ /^ecommerce_cdc\./ { seen++; if ($6 != "0") bad=1 }
    END { exit !(seen >= 6 && !bad) }
  ' <<<"$lag"; then
    sink_caught_up=true
    break
  fi
  sleep 2
done
[[ "$sink_caught_up" == true ]] || { echo "sink Kafka lag did not converge to zero" >&2; exit 1; }

for i in "${!aliases[@]}"; do
  for _ in $(seq 1 90); do
    pg_count=$(runuser -u postgres -- psql -X -d ecommerce -Atqc "SELECT count(*) FROM ${tables[$i]}")
    es_count=$(curl -fsS --netrc-file "$es_netrc" "$es_url/${aliases[$i]}/_count" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
    [[ "$pg_count" == "$es_count" ]] && break
    sleep 2
  done
  if [[ "$pg_count" != "$es_count" ]]; then
    echo "count mismatch after sink resume for ${tables[$i]}: PostgreSQL=$pg_count Elasticsearch=$es_count" >&2
    exit 1
  fi
done
wait_connector_running ecommerce-postgres-source || {
  echo "source connector is not RUNNING after reindex" >&2
  exit 1
}

completed=true
echo "Full reindex and alias switch completed with suffix $suffix"
