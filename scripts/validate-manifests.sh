#!/usr/bin/env bash
set -euo pipefail

STRIMZI_VERSION="${STRIMZI_VERSION:-1.1.0}"
KUBECONFORM_VERSION="${KUBECONFORM_VERSION:-0.7.0}"
workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT

bundle="$workdir/strimzi.yaml"
schemas="$workdir/schemas"
bin="$workdir/bin"
mkdir -p "$schemas" "$bin"

curl -fsSL -o "$bundle" \
  "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml"

python3 - "$bundle" "$schemas" <<'PY'
import json
import pathlib
import sys
import yaml

bundle = pathlib.Path(sys.argv[1])
schema_dir = pathlib.Path(sys.argv[2])
required = {"KafkaConnect", "KafkaConnector"}
written = set()

for document in yaml.safe_load_all(bundle.read_text()):
    if not isinstance(document, dict) or document.get("kind") != "CustomResourceDefinition":
        continue
    spec = document.get("spec", {})
    kind = spec.get("names", {}).get("kind")
    if kind not in required:
        continue
    for version in spec.get("versions", []):
        if version.get("name") != "v1" or not version.get("served"):
            continue
        path = schema_dir / f"{kind.lower()}-{spec['group']}-v1.json"
        path.write_text(json.dumps(version["schema"]["openAPIV3Schema"]))
        written.add(kind)

missing = required - written
if missing:
    raise SystemExit(f"Strimzi bundle is missing v1 schemas: {sorted(missing)}")
PY

GOBIN="$bin" go install "github.com/yannh/kubeconform/cmd/kubeconform@v${KUBECONFORM_VERSION}"

"$bin/kubeconform" -strict -summary \
  -schema-location default \
  -schema-location "$schemas/{{.ResourceKind}}-{{.Group}}-{{.ResourceAPIVersion}}.json" \
  deploy/connect/kafka-connect.yml \
  deploy/connect/postgres-source.yml \
  deploy/connect/elasticsearch-sink.yml \
  tests/acceptance/connectors.yml
