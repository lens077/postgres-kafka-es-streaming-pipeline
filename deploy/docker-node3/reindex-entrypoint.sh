#!/bin/sh
set -eu

secret_dir=/run/cdc-secrets
for file in postgres.properties elasticsearch-reindex.properties; do
  if [ ! -s "${secret_dir}/${file}" ]; then
    echo "missing required secret: ${secret_dir}/${file}" >&2
    exit 1
  fi
done

property() {
  sed -n "s/^$1=//p" "$2"
}

export DB_USER
DB_USER=$(property username "${secret_dir}/postgres.properties")
export DB_PASSWORD
DB_PASSWORD=$(property password "${secret_dir}/postgres.properties")
export ES_USERNAME
ES_USERNAME=$(property username "${secret_dir}/elasticsearch-reindex.properties")
export ES_PASSWORD
ES_PASSWORD=$(property password "${secret_dir}/elasticsearch-reindex.properties")

exec /app/reindex
