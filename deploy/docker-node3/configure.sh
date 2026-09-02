#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
es_url=http://127.0.0.1:9200
connect_url=http://127.0.0.1:8083
configure_connectors=${CONFIGURE_CONNECTORS:-true}
expected_es_version=${ELASTICSEARCH_VERSION:-9.4.5}
[[ "$configure_connectors" == true || "$configure_connectors" == false ]] || {
  echo "CONFIGURE_CONNECTORS must be true or false" >&2
  exit 1
}

for file in secrets/elastic_password secrets/elasticsearch.properties secrets/elasticsearch-reindex.properties index-mappings.json; do
  [[ -s "$file" ]] || { echo "missing secret file: $file" >&2; exit 1; }
done
elastic_password=$(<secrets/elastic_password)
es_netrc=$(mktemp)
es_user_payload=$(mktemp)
template_dir=$(mktemp -d)
trap 'rm -f "$es_netrc" "$es_user_payload"; rm -rf "$template_dir"' EXIT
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

es_version=$(es_curl "$es_url" | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"]["number"])')
if [[ "$es_version" != "$expected_es_version" ]]; then
  echo "Elasticsearch version is $es_version, expected $expected_es_version" >&2
  exit 1
fi
nodes_plugins=$(es_curl "$es_url/_nodes/plugins")
python3 - "$nodes_plugins" <<'PY'
import json
import sys
nodes = json.loads(sys.argv[1]).get('nodes', {})
if not nodes:
    raise SystemExit('Elasticsearch returned no nodes')
for node_id, node in nodes.items():
    plugins = {plugin['name'] for plugin in node.get('plugins', [])}
    if 'analysis-ik' not in plugins:
        raise SystemExit(f'Elasticsearch node {node_id} is missing required analysis-ik plugin')
PY

plugins=$(curl --fail --silent "$connect_url/connector-plugins")
python3 - "$plugins" <<'PY'
import json
import sys
plugins = {item['class']: item.get('version') for item in json.loads(sys.argv[1])}
required = {
    'io.debezium.connector.postgresql.PostgresConnector',
    'io.confluent.connect.elasticsearch.ElasticsearchSinkConnector',
}
missing = required - plugins.keys()
if missing:
    raise SystemExit(f'missing Kafka Connect plugins: {sorted(missing)}')
sink_version = plugins['io.confluent.connect.elasticsearch.ElasticsearchSinkConnector']
if sink_version != '15.2.0-SNAPSHOT':
    raise SystemExit(f'unexpected Elasticsearch Sink version: {sink_version}')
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

es_curl -X PUT "$es_url/_security/role/ecommerce_cdc_reindex" \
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

create_es_user() {
  local properties_file=$1 username=$2 role=$3
  python3 - "$properties_file" "$role" <<'PY' >"$es_user_payload"
import json
import pathlib
import sys
properties = dict(
    line.split('=', 1)
    for line in pathlib.Path(sys.argv[1]).read_text().splitlines()
    if '=' in line
)
print(json.dumps({'password': properties['password'], 'roles': [sys.argv[2]]}))
PY
  es_curl -X POST "$es_url/_security/user/$username" \
    -H 'Content-Type: application/json' \
    --data-binary "@$es_user_payload" >/dev/null
}
create_es_user secrets/elasticsearch.properties cdc_sink ecommerce_cdc_sink
create_es_user secrets/elasticsearch-reindex.properties cdc_reindex ecommerce_cdc_reindex

python3 - index-mappings.json "$template_dir" <<'PY'
import json
import pathlib
import sys

mappings = json.loads(pathlib.Path(sys.argv[1]).read_text())
output_dir = pathlib.Path(sys.argv[2])
for alias, mapping in mappings.items():
    payload = {
        'index_patterns': [f'{alias}_v*'],
        'priority': 200,
        'template': {
            'settings': {
                'index.number_of_shards': 1,
                'index.number_of_replicas': 0,
            },
            'mappings': mapping,
        },
    }
    (output_dir / f'{alias}.json').write_text(json.dumps(payload))
PY
for template in "$template_dir"/*.json; do
  alias=$(basename "$template" .json)
  es_curl -X PUT "$es_url/_index_template/ecommerce-cdc-${alias}" \
    -H 'Content-Type: application/json' --data-binary "@$template" >/dev/null
done

aliases=(
  ecommerce_orders_order_main
  ecommerce_orders_order_item
  ecommerce_orders_order_log
  ecommerce_products_skus
  ecommerce_products_spus
  ecommerce_products_sale_detail
  ecommerce_catalog_products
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
  alias_state=$(es_curl "$es_url/_alias/$alias")
  python3 - "$alias" "$alias_state" <<'PY'
import json
import sys
alias = sys.argv[1]
state = json.loads(sys.argv[2])
write_indices = [index for index, body in state.items() if body['aliases'][alias].get('is_write_index') is True]
if len(write_indices) != 1:
    raise SystemExit(f'alias {alias} must have exactly one write index, found {write_indices}')
PY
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

if [[ "$configure_connectors" == true ]]; then
  put_connector ecommerce-elasticsearch-sink connectors/elasticsearch-sink.json
  put_connector ecommerce-postgres-source connectors/postgres-source.json
  wait_connector ecommerce-elasticsearch-sink
  wait_connector ecommerce-postgres-source
  echo "Elasticsearch and both CDC connectors are running"
else
  echo "Elasticsearch is initialized; connector configuration was intentionally skipped"
fi
