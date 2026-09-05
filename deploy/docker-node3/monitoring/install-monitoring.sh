#!/usr/bin/env bash
# 在 node3 上安装/更新 CDC 链监控：Connect REST 状态 exporter + VM 抓取目标 + vmalert 规则。
# 幂等，可重复执行。依赖 Pigsty 既有的 vmetrics(8428)/vmalert(8880)/kafka job file_sd。
set -euo pipefail
export LC_ALL=C

if [[ $EUID -ne 0 ]]; then
  echo "run this script as root on node3" >&2
  exit 1
fi

base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
targets_dir=/infra/targets/kafka
rules_dir=/infra/rules
exporter_port=9405

for command in python3 curl install systemctl; do
  command -v "$command" >/dev/null || { echo "missing command: $command" >&2; exit 1; }
done
[[ -d $targets_dir ]] || { echo "$targets_dir not found: Pigsty kafka file_sd job is required" >&2; exit 1; }
[[ -d $rules_dir ]] || { echo "$rules_dir not found: Pigsty vmalert rules dir is required" >&2; exit 1; }
python3 - "$base_dir/rules-ecommerce-cdc.yml" "$base_dir/targets-kafka-cdc-connect.yml" <<'PY'
import sys
try:
    import yaml  # type: ignore
except ImportError:  # 没有 PyYAML 时由 vmalert -dryRun 兜底
    sys.exit(0)
for path in sys.argv[1:]:
    with open(path, encoding="utf-8") as handle:
        yaml.safe_load(handle)
PY

# 1. exporter
install -m 0755 "$base_dir/cdc-connect-exporter.py" /usr/local/bin/cdc-connect-exporter.py
install -m 0644 "$base_dir/cdc-connect-exporter.service" /etc/systemd/system/cdc-connect-exporter.service
systemctl daemon-reload
systemctl enable --now cdc-connect-exporter.service >/dev/null
systemctl restart cdc-connect-exporter.service
for _ in $(seq 1 20); do
  if curl -fsS "http://127.0.0.1:${exporter_port}/metrics" | grep -q '^cdc_connect_up 1$'; then break; fi
  sleep 1
done
curl -fsS "http://127.0.0.1:${exporter_port}/metrics" | grep -q '^cdc_connect_up 1$' \
  || { echo "exporter did not report cdc_connect_up 1 (is cdc-connect running?)" >&2; exit 1; }

# 2. 抓取目标（VictoriaMetrics file_sd 自动重读，无需重启）
install -m 0644 "$base_dir/targets-kafka-cdc-connect.yml" "$targets_dir/cdc-connect.yml"

# 3. vmalert 规则：先 dry-run 再落盘再热加载
if command -v vmalert >/dev/null; then
  vmalert -dryRun -rule="$base_dir/rules-ecommerce-cdc.yml" >/dev/null
fi
install -m 0644 "$base_dir/rules-ecommerce-cdc.yml" "$rules_dir/ecommerce-cdc.yml"
systemctl reload vmalert.service 2>/dev/null || systemctl kill -s HUP vmalert.service
sleep 2
groups=$(curl -fsS http://127.0.0.1:8880/api/v1/rules | python3 -c 'import json,sys; d=json.load(sys.stdin); print(sum(len(g["rules"]) for g in d["data"]["groups"] if g["name"]=="ecommerce-cdc"))')
[[ $groups -gt 0 ]] || { echo "vmalert did not load group ecommerce-cdc" >&2; exit 1; }

echo "cdc monitoring installed: exporter 127.0.0.1:${exporter_port}, target ${targets_dir}/cdc-connect.yml, ${groups} alert rules in ${rules_dir}/ecommerce-cdc.yml"
