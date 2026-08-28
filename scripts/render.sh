#!/usr/bin/env bash
set -euo pipefail

mode="${1:-strimzi-kafka}"
case "$mode" in
  strimzi-kafka)
    kubectl kustomize deploy/connect
    ;;
  external-kafka)
    : "${KAFKA_EXTERNAL_IP:?set KAFKA_EXTERNAL_IP to the routable broker/bootstrap IP}"
    if [[ ! "$KAFKA_EXTERNAL_IP" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]; then
      echo "KAFKA_EXTERNAL_IP must be an IPv4 address" >&2
      exit 2
    fi
    kubectl kustomize deploy/overlays/external-kafka | \
      sed "s/192\.0\.2\.1/${KAFKA_EXTERNAL_IP}/g"
    ;;
  *)
    echo "usage: $0 [strimzi-kafka|external-kafka]" >&2
    exit 2
    ;;
esac
