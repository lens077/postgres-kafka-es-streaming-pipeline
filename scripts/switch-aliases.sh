#!/usr/bin/env bash
set -euo pipefail

: "${ES_URL:?set ES_URL}"
: "${ES_INDEX_SUFFIX:?set ES_INDEX_SUFFIX, for example _v20260828}"

if [[ "$ES_INDEX_SUFFIX" != _v* ]]; then
  echo "ES_INDEX_SUFFIX must start with _v" >&2
  exit 1
fi

indices=(
  ecommerce_orders_order_main
  ecommerce_orders_order_item
  ecommerce_orders_order_log
  ecommerce_products_skus
  ecommerce_products_spus
  ecommerce_products_sale_detail
)

curl_args=(-fsS)
if [[ -n "${ES_USERNAME:-}" ]]; then
  : "${ES_PASSWORD:?set ES_PASSWORD}"
  curl_args+=(-u "${ES_USERNAME}:${ES_PASSWORD}")
fi

for alias in "${indices[@]}"; do
  target="${alias}${ES_INDEX_SUFFIX}"
  code=$(curl "${curl_args[@]}" -o /dev/null -w '%{http_code}' "${ES_URL}/${target}")
  if [[ "$code" != "200" ]]; then
    echo "target index ${target} is unavailable (HTTP ${code})" >&2
    exit 1
  fi
  count=$(curl "${curl_args[@]}" "${ES_URL}/${target}/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
  if [[ "$count" -eq 0 && "${ALLOW_EMPTY_INDEXES:-false}" != "true" ]]; then
    echo "target index ${target} is empty; set ALLOW_EMPTY_INDEXES=true only if expected" >&2
    exit 1
  fi
done

actions=$(python3 - "$ES_INDEX_SUFFIX" "${indices[@]}" <<'PY'
import json
import sys
suffix = sys.argv[1]
aliases = sys.argv[2:]
actions = []
for alias in aliases:
    actions.append({"remove": {"index": f"{alias}_v*", "alias": alias, "must_exist": False}})
    actions.append({"add": {"index": alias + suffix, "alias": alias, "is_write_index": True}})
print(json.dumps({"actions": actions}))
PY
)

curl "${curl_args[@]}" -X POST "${ES_URL}/_aliases" \
  -H 'Content-Type: application/json' \
  --data-binary "$actions" >/dev/null

echo "Switched ${#indices[@]} aliases to suffix ${ES_INDEX_SUFFIX}"
