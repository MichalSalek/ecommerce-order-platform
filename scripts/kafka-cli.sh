#!/usr/bin/env bash
# Runs a Kafka command-line tool in the broker pod of the kind cluster as the "ops" superuser:
#   scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group payments
#   scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders.events.v1
#   scripts/kafka-cli.sh kafka-acls.sh --list
# It adds --bootstrap-server and the login: a properties file in the pod's /tmp, written from the
# "ops" secret through stdin, so the password does not appear on any command line.
set -euo pipefail
[[ $# -ge 1 ]] || { echo "usage: $0 kafka-<tool>.sh [arguments]" >&2; exit 2; }
ns=${NAMESPACE:-shop}
pod=$(kubectl -n "$ns" get pod -l strimzi.io/cluster=kafka,strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')
{
  echo 'security.protocol=SASL_PLAINTEXT'
  echo 'sasl.mechanism=SCRAM-SHA-512'
  printf 'sasl.jaas.config=%s\n' "$(kubectl -n "$ns" get secret ops -o jsonpath='{.data.sasl\.jaas\.config}' | base64 -d)"
} | kubectl -n "$ns" exec -i "$pod" -c kafka -- sh -c 'umask 077 && cat > /tmp/ops.properties'
tool=$1
shift
# A small heap: the tool shares the broker container's memory limit with the broker.
exec kubectl -n "$ns" exec "$pod" -c kafka -- env KAFKA_HEAP_OPTS=-Xmx64m "/opt/kafka/bin/$tool" \
  --bootstrap-server localhost:9092 --command-config /tmp/ops.properties "$@"
