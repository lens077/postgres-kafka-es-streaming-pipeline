#!/usr/bin/env bash
set -euo pipefail

: "${PG_DSN:?set PG_DSN to a dedicated acceptance database}"
: "${ES_URL:?set ES_URL}"
: "${CONNECT_URL:?set CONNECT_URL}"

INDEX="${TEST_INDEX:-ecommerce_cdc_acceptance_rows}"
SCHEMA="${TEST_SCHEMA:-cdc_acceptance}"
TABLE="${TEST_TABLE:-rows}"
TOPIC="${TEST_TOPIC:-ecommerce_cdc.${SCHEMA}.${TABLE}}"
CONNECTOR="${TEST_SINK_CONNECTOR:-cdc-acceptance-elasticsearch-sink}"
BIGINT_ID=1234567890123456

es_curl() {
  local args=(-fsS)
  if [[ -n "${ES_USERNAME:-}" ]]; then
    args+=(-u "${ES_USERNAME}:${ES_PASSWORD:?set ES_PASSWORD}")
  fi
  curl "${args[@]}" "$@"
}

wait_for() {
  local description=$1
  shift
  for _ in {1..60}; do
    if "$@"; then
      return 0
    fi
    sleep 2
  done
  echo "timed out waiting for ${description}" >&2
  return 1
}

document_contains() {
  es_curl "${ES_URL}/${INDEX}/_doc/${BIGINT_ID}" | grep -q "$1"
}

document_is_missing() {
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' "${ES_URL}/${INDEX}/_doc/${BIGINT_ID}")
  [[ "$code" == "404" ]]
}

cleanup() {
  psql "$PG_DSN" -v ON_ERROR_STOP=1 -c "DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE" >/dev/null 2>&1 || true
  es_curl -X DELETE "${ES_URL}/${INDEX}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

connector_status=$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR}/status")
if ! grep -Eq '"state"[[:space:]]*:[[:space:]]*"RUNNING"' <<<"$connector_status"; then
  echo "$connector_status" >&2
  exit 1
fi

psql "$PG_DSN" -v ON_ERROR_STOP=1 <<SQL
DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE;
CREATE SCHEMA ${SCHEMA};
CREATE TABLE ${SCHEMA}.${TABLE} (
  id bigint PRIMARY KEY,
  order_no text NOT NULL,
  amount numeric(18,2) NOT NULL,
  payload jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);
SQL

es_curl -X PUT "${ES_URL}/${INDEX}" -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"id":{"type":"long"},"order_no":{"type":"keyword"},"amount":{"type":"double"},"created_at":{"type":"date"}}}}' >/dev/null

# The dedicated acceptance connector must map TOPIC to INDEX before this script runs.
psql "$PG_DSN" -v ON_ERROR_STOP=1 -c \
  "INSERT INTO ${SCHEMA}.${TABLE}(id, order_no, amount, payload) VALUES (${BIGINT_ID}, 'A-1001', 650.50, '{\"stage\":\"created\"}')"
wait_for "insert with exact bigint id" document_contains '"found":true'

psql "$PG_DSN" -v ON_ERROR_STOP=1 -c \
  "UPDATE ${SCHEMA}.${TABLE} SET order_no='A-1001-updated', payload='{\"stage\":\"updated\"}' WHERE id=${BIGINT_ID}"
wait_for "full-document update" document_contains 'A-1001-updated'

psql "$PG_DSN" -v ON_ERROR_STOP=1 -c \
  "DELETE FROM ${SCHEMA}.${TABLE} WHERE id=${BIGINT_ID}"
wait_for "tombstone delete" document_is_missing

status=$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR}/status")
if grep -q 'FAILED' <<<"$status"; then
  echo "$status" >&2
  exit 1
fi

echo "CDC acceptance passed: insert, update, bigint key, and delete"
