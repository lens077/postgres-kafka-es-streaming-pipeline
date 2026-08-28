#!/usr/bin/env bash
set -euo pipefail

remote_host=${REMOTE_HOST:-node3}
remote_dir=${REMOTE_DIR:-/home/docker/ecommerce-cdc}
ssh_options=(-o ServerAliveInterval=15 -o ServerAliveCountMax=8 -o TCPKeepAlive=yes)
rsync_ssh='ssh -o ServerAliveInterval=15 -o ServerAliveCountMax=8 -o TCPKeepAlive=yes'
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$base_dir/../.." && pwd)
printf -v remote_dir_q '%q' "$remote_dir"

# remote_dir_q is escaped locally before interpolation.
# shellcheck disable=SC2029
ssh "${ssh_options[@]}" "$remote_host" "install -d -m 0750 ${remote_dir_q} ${remote_dir_q}/reindex-src ${remote_dir_q}/scripts"
rsync -az -e "$rsync_ssh" \
  --exclude .gitignore \
  --exclude plugins/ \
  --exclude secrets/ \
  "$base_dir/" "$remote_host:$remote_dir/"
(
  cd "$repo_dir"
  rsync -az --delete --relative -e "$rsync_ssh" \
    ./Dockerfile ./go.mod ./go.sum ./cmd ./internal ./pkg \
    "$remote_host:$remote_dir/reindex-src/"
)
rsync -az -e "$rsync_ssh" "$repo_dir/scripts/switch-aliases.sh" "$remote_host:$remote_dir/scripts/"
# shellcheck disable=SC2029
ssh "${ssh_options[@]}" "$remote_host" "chmod 0555 ${remote_dir_q}/install.sh ${remote_dir_q}/configure.sh ${remote_dir_q}/test.sh ${remote_dir_q}/connect-entrypoint.sh ${remote_dir_q}/reindex.sh ${remote_dir_q}/reindex-entrypoint.sh ${remote_dir_q}/rollback-es8.sh ${remote_dir_q}/scripts/switch-aliases.sh; ${remote_dir_q}/install.sh"
