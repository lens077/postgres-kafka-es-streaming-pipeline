#!/usr/bin/env bash
set -euo pipefail

remote_host=${REMOTE_HOST:-node3}
remote_dir=${REMOTE_DIR:-/home/docker/ecommerce-cdc}
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
printf -v remote_dir_q '%q' "$remote_dir"

# remote_dir_q is escaped locally before interpolation.
# shellcheck disable=SC2029
ssh "$remote_host" "install -d -m 0750 ${remote_dir_q}"
rsync -az \
  --exclude .gitignore \
  --exclude plugins/ \
  --exclude secrets/ \
  "$base_dir/" "$remote_host:$remote_dir/"
# shellcheck disable=SC2029
ssh "$remote_host" "chmod 0555 ${remote_dir_q}/install.sh ${remote_dir_q}/configure.sh ${remote_dir_q}/test.sh ${remote_dir_q}/connect-entrypoint.sh; ${remote_dir_q}/install.sh"
