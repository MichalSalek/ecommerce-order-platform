#!/usr/bin/env bash
# Removes one API pod of orders and inventory the normal way (SIGTERM, graceful shutdown), then
# crashes a payments container with SIGKILL on its node, so it gets no chance to leave the
# consumer group, and waits until every deployment is available again.
set -euo pipefail
pod() { kubectl -n shop get pod -l "app.kubernetes.io/name=$1,app.kubernetes.io/component=api" -o name | head -1; }
kubectl -n shop delete "$(pod orders)" --wait=false
sleep 5
kubectl -n shop delete "$(pod inventory)" --wait=false
sleep 5
victim=$(pod payments)
node=$(kubectl -n shop get "$victim" -o jsonpath='{.spec.nodeName}')
container=$(docker exec "$node" crictl ps --quiet --name '^payments$' --label "io.kubernetes.pod.name=${victim#pod/}")
docker exec "$node" crictl stop --timeout 0 "$container" >/dev/null
echo "crashed $victim on $node"
sleep 30
kubectl -n shop rollout status deploy/orders deploy/inventory deploy/payments --timeout=180s
