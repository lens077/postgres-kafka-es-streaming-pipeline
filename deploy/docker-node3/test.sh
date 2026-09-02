#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"

for file in secrets/app.properties secrets/elastic_password; do
  [[ -s "$file" ]] || { echo "missing secret file: $file" >&2; exit 1; }
done

app_password=$(sed -n 's/^password=//p' secrets/app.properties)
elastic_password=$(<secrets/elastic_password)
es_netrc=$(mktemp)
printf 'machine 127.0.0.1 login elastic password %s\n' "$elastic_password" >"$es_netrc"
trap 'rm -f "$es_netrc"' EXIT
pg=(psql -X -v ON_ERROR_STOP=1 -h 10.10.21.172 -p 5432 -U app -d ecommerce)
es_url=http://127.0.0.1:9200
connect_url=http://127.0.0.1:8083
export PGPASSWORD=$app_password

tables=(
  orders.order_main
  orders.order_item
  orders.order_log
  products.skus
  products.spus
  products.sale_detail
  products.search_catalog
)
aliases=(
  ecommerce_orders_order_main
  ecommerce_orders_order_item
  ecommerce_orders_order_log
  ecommerce_products_skus
  ecommerce_products_spus
  ecommerce_products_sale_detail
  ecommerce_catalog_products
)

es_curl() {
  curl --fail --silent --show-error --netrc-file "$es_netrc" "$@"
}

connector_running() {
  local name=$1 status
  status=$(curl --fail --silent "$connect_url/connectors/$name/status")
  python3 - "$status" <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
assert status['connector']['state'] == 'RUNNING'
assert status['tasks'] and all(task['state'] == 'RUNNING' for task in status['tasks'])
PY
}
wait_connectors() {
  for _ in $(seq 1 90); do
    if connector_running ecommerce-postgres-source 2>/dev/null && \
      connector_running ecommerce-elasticsearch-sink 2>/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "connectors did not return to RUNNING" >&2
  return 1
}
wait_sink_lag_zero() {
  local lag
  for _ in $(seq 1 90); do
    lag=$(/opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server 10.10.21.172:9092 \
      --command-config /etc/kafka/admin.properties \
      --group connect-ecommerce-elasticsearch-sink --describe 2>/dev/null || true)
    if awk '
      NR > 1 && $2 ~ /^ecommerce_cdc\./ { seen++; if ($6 != "0") bad=1 }
      END { exit !(seen >= 6 && !bad) }
    ' <<<"$lag"; then
      return 0
    fi
    sleep 2
  done
  echo "sink Kafka lag did not converge to zero" >&2
  return 1
}
wait_connectors

es_curl "$es_url" | python3 -c 'import json,sys; assert json.load(sys.stdin)["version"]["number"] == "9.4.5"'
es_curl "$es_url/_nodes/plugins" | python3 -c '
import json,sys
data=json.load(sys.stdin)
assert data["nodes"]
assert all("analysis-ik" in {p["name"] for p in node["plugins"]} for node in data["nodes"].values())
'
es_curl -H 'Content-Type: application/json' -X POST "$es_url/_analyze" \
  --data-binary '{"analyzer":"ik_smart","text":"\u4e2d\u534e\u4eba\u6c11\u5171\u548c\u56fd\u56fd\u6b4c"}' \
  | python3 -c 'import json,sys; assert [t["token"] for t in json.load(sys.stdin)["tokens"]] == ["\u4e2d\u534e\u4eba\u6c11\u5171\u548c\u56fd", "\u56fd\u6b4c"]'
es_curl "$es_url/ecommerce_products_spus/_mapping" | python3 -c '
import json,sys
mapping=next(iter(json.load(sys.stdin).values()))["mappings"]["properties"]["name"]
assert mapping["analyzer"] == "ik_max_word"
assert mapping["search_analyzer"] == "ik_smart"
'

for _ in $(seq 1 120); do
  matches=true
  for i in "${!tables[@]}"; do
    pg_count=$("${pg[@]}" -Atqc "SELECT count(*) FROM ${tables[$i]}")
    es_count=$(es_curl "$es_url/${aliases[$i]}/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
    if [[ "$pg_count" != "$es_count" ]]; then
      matches=false
      break
    fi
  done
  [[ "$matches" == true ]] && break
  sleep 2
done
[[ "${matches:-false}" == true ]] || { echo "initial snapshot counts did not converge" >&2; exit 1; }

id=9223372036854775000
alias=ecommerce_products_sale_detail
existing_order_no=$("${pg[@]}" -Atqc "SELECT order_no FROM products.sale_detail WHERE id=${id}")
if [[ -n "$existing_order_no" && "$existing_order_no" != CDC-ACCEPTANCE-* && "$existing_order_no" != CDC-RESTART-RECOVERY ]]; then
  echo "reserved acceptance ID is already used by a non-test row; refusing to modify it" >&2
  exit 1
fi
connect_stopped=false
cleanup() {
  if [[ "$connect_stopped" == true ]]; then
    docker compose start connect >/dev/null 2>&1 || true
  fi
  "${pg[@]}" -qAtc "DELETE FROM products.sale_detail WHERE id=${id}" >/dev/null 2>&1 || true
  rm -f "$es_netrc"
}
trap cleanup EXIT
"${pg[@]}" -qAtc "DELETE FROM products.sale_detail WHERE id=${id}" >/dev/null

"${pg[@]}" -qAtc "
INSERT INTO products.sale_detail (
  id, order_no, merchant_id, spu_id, sku_id, category_id, brand_id,
  quantity, price, total_amount, type, paid_at, dt
) VALUES (
  ${id}, 'CDC-ACCEPTANCE-1', '00000000-0000-0000-0000-000000000001',
  1, 1, 1, 1, 1, 12.34, 12.34, 'paid', now(), current_date
);" >/dev/null

wait_document() {
  local expected=$1
  for _ in $(seq 1 60); do
    if es_curl "$es_url/$alias/_doc/$id" 2>/dev/null | \
      python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["_source"]["order_no"]==sys.argv[1]; assert str(d["_source"]["id"])=="9223372036854775000"; assert isinstance(d["_source"]["dt"], int)' "$expected" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "document did not reach expected state: $expected" >&2
  return 1
}
wait_missing() {
  local code
  for _ in $(seq 1 60); do
    code=$(curl --silent --output /dev/null --write-out '%{http_code}' \
      --netrc-file "$es_netrc" "$es_url/$alias/_doc/$id")
    [[ "$code" == 404 ]] && return 0
    sleep 1
  done
  echo "deleted document still exists in Elasticsearch" >&2
  return 1
}

wait_document CDC-ACCEPTANCE-1

"${pg[@]}" -qAtc "UPDATE products.sale_detail SET order_no='CDC-ACCEPTANCE-2', total_amount=24.68 WHERE id=${id}" >/dev/null
wait_document CDC-ACCEPTANCE-2

# Do not wait between these transactions. The final assertion covers rapid update/delete ordering.
"${pg[@]}" -qAtc "UPDATE products.sale_detail SET order_no='CDC-ACCEPTANCE-3' WHERE id=${id}" >/dev/null
"${pg[@]}" -qAtc "UPDATE products.sale_detail SET order_no='CDC-ACCEPTANCE-4' WHERE id=${id}" >/dev/null
"${pg[@]}" -qAtc "DELETE FROM products.sale_detail WHERE id=${id}" >/dev/null

wait_missing

# Commit a row while Connect is down. After restart, Debezium must resume from
# its slot and the sink must resume from Kafka-managed offsets.
docker compose stop --timeout 30 connect >/dev/null
connect_stopped=true
"${pg[@]}" -qAtc "
INSERT INTO products.sale_detail (
  id, order_no, merchant_id, spu_id, sku_id, category_id, brand_id,
  quantity, price, total_amount, type, paid_at, dt
) VALUES (
  ${id}, 'CDC-RESTART-RECOVERY', '00000000-0000-0000-0000-000000000001',
  1, 1, 1, 1, 1, 12.34, 12.34, 'paid', now(), current_date
);" >/dev/null
docker compose start connect >/dev/null
connect_stopped=false
wait_connectors
wait_document CDC-RESTART-RECOVERY
"${pg[@]}" -qAtc "DELETE FROM products.sale_detail WHERE id=${id}" >/dev/null
wait_missing

wait_connectors
wait_sink_lag_zero
trap - EXIT
rm -f "$es_netrc"
unset PGPASSWORD

echo "CDC acceptance passed: snapshot, bigint ID, insert, update, ordering, delete, and restart recovery"
