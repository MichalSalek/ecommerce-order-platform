#!/usr/bin/env bash
# Removes one API pod of each service: orders and inventory get a normal shutdown, payments is
# killed without one (as in a node crash), then waits while the replacements start.
set -euo pipefail
pod() { kubectl -n shop get pod -l "app.kubernetes.io/name=$1,app.kubernetes.io/component=api" -o name | head -1; }
kubectl -n shop delete "$(pod orders)" --wait=false
sleep 5
kubectl -n shop delete "$(pod inventory)" --wait=false
sleep 5
kubectl -n shop delete "$(pod payments)" --grace-period=0 --force
sleep 30
kubectl -n shop rollout status deploy/orders deploy/inventory deploy/payments --timeout=120s
