#!/usr/bin/env bash

set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
run=prague-kafka-test-$$
certificates=$(mktemp -d)

stop() {
  docker rm --force --volumes "$run" >/dev/null 2>&1 || true
  rm -rf "$certificates"
}
trap stop EXIT

docker ps --all --filter label=prague-kafka-test \
  --format '{{.ID}} {{.Label "prague-kafka-test"}}' |
  while read -r container pid; do
    kill -0 "$pid" 2>/dev/null ||
      docker rm --force --volumes "$container" >/dev/null 2>&1 || true
  done

(
  cd "$certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=Test authority" \
    -keyout authority.key -out authority.crt
  openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout server.key -out server.csr
  printf 'subjectAltName=DNS:localhost' >names
  openssl x509 -req -in server.csr -days 2 -extfile names -CAcreateserial \
    -CA authority.crt -CAkey authority.key -out server.crt
  openssl pkcs8 -topk8 -nocrypt -in server.key -out server.p8
  /bin/cat server.p8 server.crt authority.crt >server.pem
  chmod 755 .
  chmod 644 server.pem
) 2>/dev/null

read -r clear tls < <(
  python3 -I -c 'import random, socket
def free(port):
    try:
        socket.socket().bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
print(*[port for port in random.sample(range(20000, 32000), 50) if free(port)][:2])'
)

people='org.apache.kafka.common.security.plain.PlainLoginModule required'
people="$people user_admin=\"admin\" user_reader=\"reader\""
people="$people user_stranger=\"stranger\";"
docker run --detach --name "$run" --label "prague-kafka-test=$$" \
  --memory 768m --volume "$certificates:/certificates:ro" \
  --tmpfs /etc/kafka/secrets --tmpfs /mnt/shared/config \
  --publish "127.0.0.1:$clear:9092" --publish "127.0.0.1:$tls:9094" \
  --env KAFKA_NODE_ID=1 \
  --env KAFKA_PROCESS_ROLES=broker,controller \
  --env KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  --env KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  --env KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
  --env KAFKA_LISTENERS=CLEAR://0.0.0.0:9092,TLS://0.0.0.0:9094,INTERNAL://localhost:9095,CONTROLLER://localhost:9093 \
  --env "KAFKA_ADVERTISED_LISTENERS=CLEAR://localhost:$clear,TLS://localhost:$tls,INTERNAL://localhost:9095" \
  --env KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CLEAR:SASL_PLAINTEXT,TLS:SASL_SSL,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT \
  --env KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
  --env "KAFKA_LISTENER_NAME_CLEAR_PLAIN_SASL_JAAS_CONFIG=$people" \
  --env "KAFKA_LISTENER_NAME_TLS_PLAIN_SASL_JAAS_CONFIG=$people" \
  --env KAFKA_LISTENER_NAME_TLS_SSL_KEYSTORE_TYPE=PEM \
  --env KAFKA_LISTENER_NAME_TLS_SSL_KEYSTORE_LOCATION=/certificates/server.pem \
  --env KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
  --env "KAFKA_SUPER_USERS=User:admin;User:ANONYMOUS" \
  --env KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
  --env KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1 \
  --env KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  --env KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  --env KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  --env KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  --env KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000 \
  apache/kafka-native:4.4.0 >/dev/null

if ! grep -q "Kafka Server started" <(docker logs --follow "$run" 2>&1); then
  echo "Kafka didn't start:" >&2
  docker logs --tail 20 "$run" >&2
  exit 1
fi

export KAFKA_TEST_PORT=$clear
export KAFKA_TEST_TLS_PORT=$tls
export KAFKA_TEST_AUTHORITY=$certificates/authority.crt
export KAFKA_TEST_CONTAINER=$run
echo "Kafka is on $clear, and over TLS on $tls, while this runs." >&2

if [ $# -eq 0 ]; then
  cd "$root"
  set -- gleam test
fi
"$@"
