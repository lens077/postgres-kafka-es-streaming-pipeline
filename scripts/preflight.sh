#!/usr/bin/env bash
set -euo pipefail

KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
CONNECT_NAME="${CONNECT_NAME:-cdc-connect}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-my-cluster-kafka-bootstrap.kafka.svc:9092}"
ES_URL="${ES_URL:-http://elasticsearch.search.svc:9200}"
PG_NAMESPACE="${PG_NAMESPACE:-postgresql}"
PG_CLUSTER="${PG_CLUSTER:-pg-main}"

failures=0
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  failures=$((failures + 1))
}
pass() {
  printf 'PASS: %s\n' "$*"
}

context=$(kubectl config current-context 2>/dev/null || true)
[[ -n "$context" ]] || fail "no current Kubernetes context"
[[ -z "${EXPECTED_CONTEXT:-}" || "$context" == "$EXPECTED_CONTEXT" ]] || \
  fail "current context is ${context}, expected ${EXPECTED_CONTEXT}"

if kubectl get crd kafkaconnects.kafka.strimzi.io >/dev/null 2>&1 && \
   kubectl get crd kafkaconnectors.kafka.strimzi.io >/dev/null 2>&1; then
  pass "Strimzi KafkaConnect CRDs are installed"
else
  fail "Strimzi KafkaConnect CRDs are missing"
fi

if kubectl get namespace "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
  pass "namespace ${KAFKA_NAMESPACE} exists"
else
  fail "namespace ${KAFKA_NAMESPACE} does not exist"
fi

probe_pod="cdc-preflight-$RANDOM"
probe_image="${PROBE_IMAGE:-nicolaka/netshoot:v0.15}"
probe() {
  kubectl -n "$KAFKA_NAMESPACE" run "$probe_pod" --rm -i --restart=Never \
    --image="$probe_image" --command -- "$@"
}

if kubectl get namespace "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
  if probe sh -c "nc -zvw5 '${KAFKA_BOOTSTRAP%:*}' '${KAFKA_BOOTSTRAP##*:}'" >/dev/null 2>&1; then
    pass "Kafka bootstrap ${KAFKA_BOOTSTRAP} is reachable from the cluster"
  else
    fail "Kafka bootstrap ${KAFKA_BOOTSTRAP} is not reachable from the cluster"
  fi

  es_host_port=${ES_URL#*://}
  es_host_port=${es_host_port%%/*}
  if probe sh -c "nc -zvw5 '${es_host_port%:*}' '${es_host_port##*:}'" >/dev/null 2>&1; then
    pass "Elasticsearch ${ES_URL} is reachable from the cluster"
  else
    fail "Elasticsearch ${ES_URL} is not reachable from the cluster"
  fi
fi

wal_level=$(kubectl -n "$PG_NAMESPACE" get cluster "$PG_CLUSTER" \
  -o jsonpath='{.spec.postgresql.parameters.wal_level}' 2>/dev/null || true)
if [[ "$wal_level" == "logical" ]]; then
  pass "PostgreSQL ${PG_NAMESPACE}/${PG_CLUSTER} has wal_level=logical"
else
  fail "PostgreSQL ${PG_NAMESPACE}/${PG_CLUSTER} does not declare wal_level=logical"
fi

if ((failures > 0)); then
  printf '\nPreflight failed with %d issue(s); do not apply Connector resources.\n' "$failures" >&2
  exit 1
fi

printf '\nPreflight passed for context %s and Connect cluster %s.\n' "$context" "$CONNECT_NAME"
