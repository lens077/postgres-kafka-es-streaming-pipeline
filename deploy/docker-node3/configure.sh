#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
es_url=http://127.0.0.1:9200
connect_url=http://127.0.0.1:8083

for file in secrets/elastic_password secrets/elasticsearch.properties; do
  [[ -s "$file" ]] || { echo "missing secret file: $file" >&2; exit 1; }
done
elastic_password=$(<secrets/elastic_password)
es_netrc=$(mktemp)
es_user_payload=$(mktemp)
trap 'rm -f "$es_netrc" "$es_user_payload"' EXIT
printf 'machine 127.0.0.1 login elastic password %s\n' "$elastic_password" >"$es_netrc"

wait_http() {
  local description=$1
  shift
  for _ in $(seq 1 90); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "timed out waiting for $description" >&2
  return 1
}

es_curl() {
  curl --fail --silent --show-error --netrc-file "$es_netrc" "$@"
}

wait_http Elasticsearch es_curl "$es_url/_cluster/health"
wait_http 'Kafka Connect REST API' curl --fail --silent "$connect_url/connectors"

plugins=$(curl --fail --silent "$connect_url/connector-plugins")
python3 - "$plugins" <<'PY'
import json
import sys
plugins = {item['class'] for item in json.loads(sys.argv[1])}
required = {
    'io.debezium.connector.postgresql.PostgresConnector',
    'io.confluent.connect.elasticsearch.ElasticsearchSinkConnector',
}
missing = required - plugins
if missing:
    raise SystemExit(f'missing Kafka Connect plugins: {sorted(missing)}')
PY

es_curl -X PUT "$es_url/_security/role/ecommerce_cdc_sink" \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON' >/dev/null
{
  "cluster": ["monitor"],
  "indices": [
    {
      "names": ["ecommerce_*"],
      "privileges": ["create_index", "read", "write", "view_index_metadata"]
    }
  ]
}
JSON

python3 - <<'PY' >"$es_user_payload"
import json
from pathlib import Path
properties = dict(
    line.split('=', 1)
    for line in Path('secrets/elasticsearch.properties').read_text().splitlines()
    if '=' in line
)
print(json.dumps({"password": properties["password"], "roles": ["ecommerce_cdc_sink"]}))
PY
es_curl -X POST "$es_url/_security/user/cdc_sink" \
  -H 'Content-Type: application/json' \
  --data-binary "@$es_user_payload" >/dev/null

es_curl -X PUT "$es_url/_index_template/ecommerce-cdc-v1" \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON' >/dev/null
{
  "index_patterns": ["ecommerce_*_v*"],
  "priority": 100,
  "template": {
    "settings": {
      "index.number_of_shards": 1,
      "index.number_of_replicas": 0
    },
    "mappings": {
      "dynamic": true,
      "dynamic_templates": [
        {
          "ids_as_keywords": {
            "match": "*_id",
            "mapping": {"type": "keyword"}
          }
        },
        {
          "timestamps_as_dates": {
            "match": "*_at",
            "mapping": {"type": "date", "format": "strict_date_optional_time||epoch_millis"}
          }
        }
      ],
      "properties": {
        "id": {"type": "long"}
      }
    }
  }
}
JSON

aliases=(
  ecommerce_orders_order_main
  ecommerce_orders_order_item
  ecommerce_orders_order_log
  ecommerce_products_skus
  ecommerce_products_spus
  ecommerce_products_sale_detail
)
for alias in "${aliases[@]}"; do
  index="${alias}_v1"
  if ! es_curl --head "$es_url/$index" >/dev/null 2>&1; then
    es_curl -X PUT "$es_url/$index" >/dev/null
  fi
  if es_curl --head "$es_url/$alias" >/dev/null 2>&1 && ! es_curl --head "$es_url/_alias/$alias" >/dev/null 2>&1; then
    echo "$alias is a concrete index; an alias with this name cannot be created" >&2
    exit 1
  fi
  if ! es_curl --head "$es_url/_alias/$alias" >/dev/null 2>&1; then
    es_curl -X POST "$es_url/_aliases" \
      -H 'Content-Type: application/json' \
      --data-binary "{\"actions\":[{\"add\":{\"index\":\"${index}\",\"alias\":\"${alias}\",\"is_write_index\":true}}]}" >/dev/null
  fi
done

put_connector() {
  local name=$1 config=$2
  response=$(curl --silent --show-error --write-out '\n%{http_code}' \
    -X PUT "$connect_url/connectors/$name/config" \
    -H 'Content-Type: application/json' --data-binary "@$config")
  code=${response##*$'\n'}
  body=${response%$'\n'*}
  if [[ ! "$code" =~ ^2 ]]; then
    echo "failed to configure $name (HTTP $code): $body" >&2
    return 1
  fi
}

put_connector ecommerce-elasticsearch-sink connectors/elasticsearch-sink.json
put_connector ecommerce-postgres-source connectors/postgres-source.json

wait_connector() {
  local name=$1
  for _ in $(seq 1 90); do
    status=$(curl --fail --silent "$connect_url/connectors/$name/status" || true)
    if python3 - "$status" <<'PY'
import json
import sys
try:
    status = json.loads(sys.argv[1])
except Exception:
    raise SystemExit(1)
if status.get('connector', {}).get('state') != 'RUNNING':
    raise SystemExit(1)
tasks = status.get('tasks', [])
if not tasks or any(task.get('state') != 'RUNNING' for task in tasks):
    raise SystemExit(1)
PY
    then
      return 0
    fi
    if grep -q 'FAILED' <<<"$status"; then
      echo "$status" >&2
      return 1
    fi
    sleep 2
  done
  echo "connector $name did not become RUNNING" >&2
  curl --silent "$connect_url/connectors/$name/status" >&2 || true
  return 1
}

wait_connector ecommerce-elasticsearch-sink
wait_connector ecommerce-postgres-source

echo "Elasticsearch and both CDC connectors are running"
