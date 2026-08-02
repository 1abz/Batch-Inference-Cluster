#!/usr/bin/env bash
# MinIO via the Bitnami chart: 2 buckets + 2 bucket-scoped users (see values).
set -euo pipefail
cd "$(dirname "$0")/.."

helm upgrade --install minio oci://registry-1.docker.io/bitnamicharts/minio \
  --namespace mlops \
  -f k8s/minio-values.yaml \
  --wait --timeout 10m

kubectl -n mlops get pods -l app.kubernetes.io/name=minio
echo "MinIO ready. Console: scripts/07-port-forward.sh then http://localhost:9001 (minioadmin/minioadmin123)"
