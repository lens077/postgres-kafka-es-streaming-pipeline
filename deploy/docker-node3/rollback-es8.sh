#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"

if [[ ! -f plugins/kafka-connect-elasticsearch/manifest.json ]] \
  || ! grep -q '"version"[[:space:]]*:[[:space:]]*"15.1.3"' plugins/kafka-connect-elasticsearch/manifest.json; then
  echo "stable Elasticsearch Sink 15.1.3 plugin is unavailable; refusing partial rollback" >&2
  exit 1
fi
docker volume inspect ecommerce-cdc-elasticsearch-data >/dev/null 2>&1 || {
  echo "preserved Elasticsearch 8 data volume is unavailable" >&2
  exit 1
}

curl -fsS -X PUT http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/pause >/dev/null 2>&1 || true
docker compose -f compose.es8-rollback.yml up -d --remove-orphans

for _ in $(seq 1 90); do
  es_health=$(docker inspect --format '{{.State.Health.Status}}' cdc-elasticsearch 2>/dev/null || true)
  connect_health=$(docker inspect --format '{{.State.Health.Status}}' cdc-connect 2>/dev/null || true)
  [[ "$es_health" == healthy && "$connect_health" == healthy ]] && break
  sleep 2
done
[[ "$es_health" == healthy && "$connect_health" == healthy ]] || {
  echo "ES8 rollback containers did not become healthy" >&2
  exit 1
}

curl -fsS -X PUT http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/resume >/dev/null
for connector in ecommerce-postgres-source ecommerce-elasticsearch-sink; do
  ready=false
  for _ in $(seq 1 90); do
    status=$(curl -fsS "http://127.0.0.1:8083/connectors/${connector}/status" 2>/dev/null || true)
    if python3 - "$status" >/dev/null 2>&1 <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
assert status['connector']['state'] == 'RUNNING'
assert status['tasks'] and all(task['state'] == 'RUNNING' for task in status['tasks'])
PY
    then
      ready=true
      break
    fi
    sleep 2
  done
  [[ "$ready" == true ]] || { echo "$connector did not recover during ES8 rollback" >&2; exit 1; }
done

es_netrc=$(mktemp)
trap 'rm -f "$es_netrc"' EXIT
printf 'machine 127.0.0.1 login elastic password %s\n' "$(<secrets/elastic_password)" >"$es_netrc"
version=$(curl -fsS --netrc-file "$es_netrc" http://127.0.0.1:9200 \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"]["number"])')
[[ "$version" == 8.19.20 ]] || { echo "rollback returned Elasticsearch $version" >&2; exit 1; }

tables=(orders.order_main orders.order_item orders.order_log products.skus products.spus products.sale_detail products.search_catalog)
aliases=(ecommerce_orders_order_main ecommerce_orders_order_item ecommerce_orders_order_log ecommerce_products_skus ecommerce_products_spus ecommerce_products_sale_detail ecommerce_catalog_products)
for i in "${!tables[@]}"; do
  converged=false
  for _ in $(seq 1 90); do
    pg_count=$(runuser -u postgres -- psql -X -d ecommerce -Atqc "SELECT count(*) FROM ${tables[$i]}")
    es_count=$(curl -fsS --netrc-file "$es_netrc" "http://127.0.0.1:9200/${aliases[$i]}/_count" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
    if [[ "$pg_count" == "$es_count" ]]; then
      converged=true
      break
    fi
    sleep 2
  done
  [[ "$converged" == true ]] || {
    echo "ES8 rollback count mismatch for ${tables[$i]}; run a full reconciliation before serving search traffic" >&2
    exit 1
  }
done

echo "Rolled back to Elasticsearch 8.19.20 and Sink 15.1.3 with converged counts"
