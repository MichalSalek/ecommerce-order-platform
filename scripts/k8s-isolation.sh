#!/usr/bin/env bash
# Checks the NetworkPolicies from two pods. An orders pod reaches its own database and Kafka but
# not another database or another service's API (its egress policy). A bare pod of the platform,
# with no egress policy of its own, is still turned away by the databases and the services
# (their ingress policies), while Kafka lets it in.
set -euo pipefail
image=$(kubectl -n shop get deploy orders -o jsonpath='{.spec.template.spec.containers[0].image}')
orders=pod/$(kubectl -n shop get pod -l app.kubernetes.io/name=orders,app.kubernetes.io/component=api -o jsonpath='{.items[0].metadata.name}')
kubectl -n shop delete pod isolation-probe --ignore-not-found --wait >/dev/null
kubectl -n shop run isolation-probe --image="$image" --image-pull-policy=IfNotPresent --restart=Never \
  --labels=app.kubernetes.io/part-of=order-platform --command -- sleep 300 >/dev/null
trap 'kubectl -n shop delete pod isolation-probe --wait=false >/dev/null' EXIT
kubectl -n shop wait --for=condition=Ready pod/isolation-probe --timeout=60s >/dev/null
failed=0
expect() {
  local from=$1 host=$2 port=$3 want=$4 got
  got=$(kubectl -n shop exec "$from" -- node -e "
    const s = require('net').connect($port, '$host')
    s.setTimeout(3000)
    s.on('connect', () => { console.log('open'); process.exit(0) })
    s.on('timeout', () => { console.log('blocked'); process.exit(0) })
    s.on('error', (e) => { console.log(e.code); process.exit(0) })")
  printf '%-22s %-28s %-8s (expected %s)\n' "${from#pod/}" "$host:$port" "$got" "$want"
  [ "$got" = "$want" ] || failed=1
}
expect "$orders" orders-db-rw 5432 open
expect "$orders" kafka-kafka-bootstrap 9092 open
expect "$orders" payments-db-rw 5432 blocked
expect "$orders" inventory-db-rw 5432 blocked
expect "$orders" payments 3003 blocked
expect isolation-probe kafka-kafka-bootstrap 9092 open
expect isolation-probe orders-db-rw 5432 blocked
expect isolation-probe payments-db-rw 5432 blocked
expect isolation-probe payments 3003 blocked
exit $failed
