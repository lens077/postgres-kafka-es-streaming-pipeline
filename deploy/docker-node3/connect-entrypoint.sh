#!/usr/bin/env bash
set -euo pipefail

secret_dir=/run/cdc-secrets
for file in kafka_username kafka_password kafka-ca.crt; do
  if [[ ! -s "${secret_dir}/${file}" ]]; then
    echo "missing required secret: ${secret_dir}/${file}" >&2
    exit 1
  fi
done

kafka_username=$(<"${secret_dir}/kafka_username")
kafka_password=$(<"${secret_dir}/kafka_password")
if [[ ! "$kafka_username" =~ ^[A-Za-z0-9._-]+$ ]] || [[ ! "$kafka_password" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "Kafka credentials contain unsupported properties-file characters" >&2
  exit 1
fi

jaas="org.apache.kafka.common.security.scram.ScramLoginModule required username=\"${kafka_username}\" password=\"${kafka_password}\";"
config=/tmp/connect-distributed.properties
umask 077
cat >"$config" <<EOF
bootstrap.servers=${KAFKA_BOOTSTRAP_SERVERS}
group.id=cdc-connect
config.storage.topic=cdc-connect-configs
offset.storage.topic=cdc-connect-offsets
status.storage.topic=cdc-connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
key.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
plugin.path=/kafka/connect
rest.port=8083
rest.advertised.host.name=connect
offset.flush.interval.ms=10000
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=${jaas}
ssl.truststore.type=PEM
ssl.truststore.location=${secret_dir}/kafka-ca.crt
ssl.endpoint.identification.algorithm=https
producer.security.protocol=SASL_SSL
producer.sasl.mechanism=SCRAM-SHA-512
producer.sasl.jaas.config=${jaas}
producer.ssl.truststore.type=PEM
producer.ssl.truststore.location=${secret_dir}/kafka-ca.crt
producer.ssl.endpoint.identification.algorithm=https
producer.acks=all
producer.enable.idempotence=true
consumer.security.protocol=SASL_SSL
consumer.sasl.mechanism=SCRAM-SHA-512
consumer.sasl.jaas.config=${jaas}
consumer.ssl.truststore.type=PEM
consumer.ssl.truststore.location=${secret_dir}/kafka-ca.crt
consumer.ssl.endpoint.identification.algorithm=https
consumer.auto.offset.reset=earliest
admin.security.protocol=SASL_SSL
admin.sasl.mechanism=SCRAM-SHA-512
admin.sasl.jaas.config=${jaas}
admin.ssl.truststore.type=PEM
admin.ssl.truststore.location=${secret_dir}/kafka-ca.crt
admin.ssl.endpoint.identification.algorithm=https
EOF

export KAFKA_LOG4J_OPTS='-Dlog4j.configuration=file:/kafka/config/log4j.properties -Dlog4j2.configurationFile=/kafka/config.orig/connect-log4j2.yaml'
exec /kafka/bin/connect-distributed.sh "$config"
