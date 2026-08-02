#!/usr/bin/env bash
# Namespace, RBAC, shared PVC and per-team MinIO credential secrets.
set -euo pipefail
cd "$(dirname "$0")/.."

kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/rbac.yaml
kubectl apply -f k8s/pvc.yaml
kubectl apply -f k8s/secrets.yaml

kubectl -n mlops get sa,pvc,secret
