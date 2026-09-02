#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

if [[ $EUID -ne 0 ]]; then
  echo "run this script as root on node3" >&2
  exit 1
fi

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"

kafka_bootstrap=10.10.21.172:9092
kafka_bin=/opt/kafka/bin
kafka_admin_config=/etc/kafka/admin.properties

for command in docker curl openssl python3 runuser; do
  command -v "$command" >/dev/null || { echo "missing command: $command" >&2; exit 1; }
done
docker compose version >/dev/null
[[ -x "$kafka_bin/kafka-topics.sh" ]] || { echo "Kafka CLI not found under $kafka_bin" >&2; exit 1; }
[[ -r "$kafka_admin_config" ]] || { echo "Kafka admin config is not readable" >&2; exit 1; }
[[ -r /etc/pki/ca.crt ]] || { echo "Kafka CA certificate is missing" >&2; exit 1; }
[[ $(sysctl -n vm.max_map_count) -ge 262144 ]] || { echo "vm.max_map_count must be at least 262144" >&2; exit 1; }

managed_container_exists=false
for container in cdc-elasticsearch cdc-connect; do
  if docker container inspect "$container" >/dev/null 2>&1; then
    managed_container_exists=true
    break
  fi
done
if [[ "$managed_container_exists" == false ]]; then
  available_kib=$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)
  [[ ${available_kib:-0} -ge 2621440 ]] || { echo "at least 2.5 GiB available memory is required for the first install" >&2; exit 1; }
fi

for port in 8083 9200; do
  if ss -H -lnt "sport = :$port" | grep -q .; then
    case "$port" in
      8083) container=cdc-connect ;;
      9200) container=cdc-elasticsearch ;;
    esac
    docker ps --format '{{.Names}}' | grep -qx "$container" || {
      echo "port $port is already used by a process outside this deployment" >&2
      exit 1
    }
  fi
done

install -d -m 0750 plugins secrets
umask 077

write_random_secret() {
  local path=$1
  if [[ ! -s "$path" ]]; then
    openssl rand -hex 32 >"$path"
  fi
}

write_random_secret secrets/elastic_password
write_random_secret secrets/elasticsearch_sink_password
write_random_secret secrets/elasticsearch_reindex_password
write_random_secret secrets/kafka_password
printf '%s\n' cdc-connect >secrets/kafka_username
install -m 0440 -o root -g root /etc/pki/ca.crt secrets/kafka-ca.crt

python3 - <<'PY' >secrets/postgres.properties.tmp
import re
import yaml
config = yaml.safe_load(open('/etc/patroni/patroni.yml'))
auth = config['postgresql']['authentication']['replication']
username = auth['username']
password = auth['password']
if username != 'replicator' or not re.fullmatch(r'[A-Za-z0-9._~!@#$%^&*()+-]+', password):
    raise SystemExit('unexpected Patroni replication credential format')
print(f'username={username}')
print(f'password={password}')
PY
mv secrets/postgres.properties.tmp secrets/postgres.properties
{
  printf 'username=cdc_sink\npassword='
  cat secrets/elasticsearch_sink_password
} >secrets/elasticsearch.properties
{
  printf 'username=cdc_reindex\npassword='
  cat secrets/elasticsearch_reindex_password
} >secrets/elasticsearch-reindex.properties
chmod 0440 secrets/*
chown root:root secrets/*
# The ES image runs as UID 1000 and accepts only 0400 or 0600 password files.
chown 1000:0 secrets/elastic_password
chmod 0400 secrets/elastic_password

kafka_cmd() {
  runuser -u kafka -- env KAFKA_HEAP_OPTS='-Xms128m -Xmx256m' "$@"
}

kafka_password=$(<secrets/kafka_password)
credential_error=$(mktemp)
trap 'rm -f "$credential_error"' EXIT
if ! kafka_cmd "$kafka_bin/kafka-configs.sh" \
  --bootstrap-server "$kafka_bootstrap" \
  --command-config "$kafka_admin_config" \
  --alter --entity-type users --entity-name cdc-connect \
  --add-config "SCRAM-SHA-512=[iterations=8192,password=${kafka_password}]" \
  >/dev/null 2>"$credential_error"; then
  rm -f "$credential_error"
  unset kafka_password
  trap - EXIT
  echo "failed to configure Kafka SCRAM credential; diagnostic output was suppressed because it may contain the password" >&2
  exit 1
fi
rm -f "$credential_error"
unset kafka_password
trap - EXIT

create_topic() {
  local topic=$1 partitions=$2 cleanup=$3
  kafka_cmd "$kafka_bin/kafka-topics.sh" \
    --bootstrap-server "$kafka_bootstrap" \
    --command-config "$kafka_admin_config" \
    --create --if-not-exists --topic "$topic" \
    --partitions "$partitions" --replication-factor 1 \
    --config "cleanup.policy=${cleanup}" >/dev/null
}

create_topic cdc-connect-configs 1 compact
create_topic cdc-connect-offsets 3 compact
create_topic cdc-connect-status 3 compact
create_topic ecommerce_cdc.elasticsearch.dlq 3 delete
for topic in \
  ecommerce_cdc.orders.order_main \
  ecommerce_cdc.orders.order_item \
  ecommerce_cdc.orders.order_log \
  ecommerce_cdc.products.skus \
  ecommerce_cdc.products.spus \
  ecommerce_cdc.products.sale_detail \
  ecommerce_cdc.products.search_catalog; do
  create_topic "$topic" 3 delete
done

add_acl() {
  kafka_cmd "$kafka_bin/kafka-acls.sh" \
    --bootstrap-server "$kafka_bootstrap" \
    --command-config "$kafka_admin_config" --add \
    --allow-principal User:cdc-connect "$@" >/dev/null
}
for operation in Read Write Describe DescribeConfigs; do
  add_acl --operation "$operation" --topic cdc-connect- --resource-pattern-type prefixed
done
for operation in Read Write Describe; do
  add_acl --operation "$operation" --topic ecommerce_cdc. --resource-pattern-type prefixed
done
# Remove the broader ACL used by the first deployment revision after narrow ACLs exist.
for prefix in cdc-connect- ecommerce_cdc.; do
  kafka_cmd "$kafka_bin/kafka-acls.sh" \
    --bootstrap-server "$kafka_bootstrap" \
    --command-config "$kafka_admin_config" --remove --force \
    --allow-principal User:cdc-connect --operation All \
    --topic "$prefix" --resource-pattern-type prefixed >/dev/null 2>&1 || true
done
add_acl --operation Read --group cdc-connect --resource-pattern-type prefixed
add_acl --operation Read --group connect- --resource-pattern-type prefixed
add_acl --operation Describe --cluster
add_acl --operation IdempotentWrite --cluster

invalid_primary_keys=$(runuser -u postgres -- psql -X -d ecommerce -At <<'SQL'
WITH targets(schema_name, table_name) AS (
  VALUES
    ('orders', 'order_main'),
    ('orders', 'order_item'),
    ('orders', 'order_log'),
    ('products', 'skus'),
    ('products', 'spus'),
    ('products', 'sale_detail')
)
SELECT schema_name || '.' || table_name
FROM targets t
WHERE COALESCE((
  SELECT string_agg(a.attname, ',' ORDER BY key.ordinality)
  FROM pg_index i
  CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key(attnum, ordinality)
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = key.attnum
  WHERE i.indrelid = to_regclass(format('%I.%I', t.schema_name, t.table_name))
    AND i.indisprimary
), '') <> 'id';
SQL
)
if [[ -n "$invalid_primary_keys" ]]; then
  echo "CDC tables must exist and use a single-column id primary key:" >&2
  printf '%s\n' "$invalid_primary_keys" >&2
  exit 1
fi

runuser -u postgres -- psql -X -v ON_ERROR_STOP=1 -d ecommerce <<'SQL' >/dev/null
GRANT CONNECT ON DATABASE ecommerce TO replicator;
GRANT USAGE ON SCHEMA orders, products TO replicator;
GRANT SELECT ON TABLE
  orders.order_main,
  orders.order_item,
  orders.order_log,
  products.skus,
  products.spus,
  products.sale_detail
TO replicator;
DO $block$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'ecommerce_cdc') THEN
    CREATE PUBLICATION ecommerce_cdc FOR TABLE
      orders.order_main,
      orders.order_item,
      orders.order_log,
      products.skus,
      products.spus,
      products.sale_detail;
  END IF;
END
$block$;
ALTER PUBLICATION ecommerce_cdc SET TABLE
  orders.order_main,
  orders.order_item,
  orders.order_log,
  products.skus,
  products.spus,
  products.sale_detail;
SQL

slot_plugin=$(runuser -u postgres -- psql -X -d ecommerce -Atqc \
  "SELECT plugin FROM pg_replication_slots WHERE slot_name='ecommerce_cdc'")
if [[ -n "$slot_plugin" && "$slot_plugin" != pgoutput ]]; then
  echo "replication slot ecommerce_cdc uses unexpected plugin: $slot_plugin" >&2
  exit 1
fi

chmod 0555 connect-entrypoint.sh configure.sh test.sh reindex.sh reindex-entrypoint.sh rollback-es8.sh scripts/switch-aliases.sh
docker compose config --quiet
docker compose build --pull elasticsearch connect
docker compose --profile tools build reindex

current_es_version=
current_es_container=false
if docker container inspect cdc-elasticsearch >/dev/null 2>&1; then
  current_es_container=true
  es_netrc=$(mktemp)
  printf 'machine 127.0.0.1 login elastic password %s\n' "$(<secrets/elastic_password)" >"$es_netrc"
  current_es_version=$(curl -fsS --netrc-file "$es_netrc" http://127.0.0.1:9200 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"]["number"])' 2>/dev/null || true)
  rm -f "$es_netrc"
fi
if [[ "$current_es_container" == true && -z "$current_es_version" ]]; then
  echo "managed Elasticsearch exists but its version cannot be verified" >&2
  exit 1
fi

migrate_from_es8=false
if [[ "$current_es_version" == 8.* ]]; then
  migrate_from_es8=true
  curl -fsS -X PUT http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/pause >/dev/null
  for _ in $(seq 1 90); do
    state=$(curl -fsS http://127.0.0.1:8083/connectors/ecommerce-elasticsearch-sink/status 2>/dev/null \
      | python3 -c 'import json,sys; print(json.load(sys.stdin)["connector"]["state"])' 2>/dev/null || true)
    [[ "$state" == PAUSED ]] && break
    sleep 2
  done
  [[ "$state" == PAUSED ]] || { echo "sink connector did not pause before ES9 migration" >&2; exit 1; }
elif [[ -n "$current_es_version" && "$current_es_version" != 9.4.5 ]]; then
  echo "refusing unsupported Elasticsearch migration from $current_es_version" >&2
  exit 1
fi

migration_complete=false
rollback_migration_on_failure() {
  local rc=$?
  trap - EXIT
  if [[ "$migrate_from_es8" == true && "$migration_complete" != true ]]; then
    echo "ES9 migration failed; restoring preserved ES8 runtime" >&2
    ./rollback-es8.sh || echo "automatic ES8 rollback failed; run ./rollback-es8.sh manually" >&2
  fi
  exit "$rc"
}
trap rollback_migration_on_failure EXIT

docker compose up -d --remove-orphans

if [[ "$migrate_from_es8" == true ]]; then
  CONFIGURE_CONNECTORS=false ELASTICSEARCH_VERSION=9.4.5 ./configure.sh
  source_ready=false
  for _ in $(seq 1 90); do
    source_state=$(curl -fsS http://127.0.0.1:8083/connectors/ecommerce-postgres-source/status 2>/dev/null || true)
    if python3 - "$source_state" >/dev/null 2>&1 <<'PY'
import json
import sys
status = json.loads(sys.argv[1])
assert status['connector']['state'] == 'RUNNING'
assert status['tasks'] and all(task['state'] == 'RUNNING' for task in status['tasks'])
PY
    then
      source_ready=true
      break
    fi
    sleep 2
  done
  [[ "$source_ready" == true ]] || { echo "source connector did not recover before reindex" >&2; exit 1; }
  RESUME_SINK_ON_FAILURE=false ./reindex.sh
else
  ELASTICSEARCH_VERSION=9.4.5 ./configure.sh
fi
migration_complete=true
trap - EXIT
