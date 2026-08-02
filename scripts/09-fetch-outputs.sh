#!/usr/bin/env bash
# Pull the .npy outputs out of MinIO and into outputs/ on the host, then
# print their shape/dtype. Uses the same throwaway data-loader pod pattern
# as scripts/05 and scripts/08, so it needs no port-forward running.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p outputs

kubectl apply -f k8s/data-loader-pod.yaml
kubectl -n mlops wait --for=condition=Ready pod/data-loader --timeout=120s

kubectl -n mlops exec data-loader -- sh -c '
  set -e
  mc alias set team-a http://minio:9000 team-a-user team-a-supersecret
  mc alias set team-b http://minio:9000 team-b-user team-b-supersecret
  mc cp team-a/team-a/outputs/job-a-001/embeddings.npy /tmp/job-a-001-embeddings.npy
  mc cp team-b/team-b/outputs/job-b-001/embeddings.npy /tmp/job-b-001-embeddings.npy
'

# `kubectl cp` shells out to `tar` inside the container; minio/mc:latest
# doesn't ship one, so stream the files out via stdout instead.
kubectl -n mlops exec data-loader -- cat /tmp/job-a-001-embeddings.npy > outputs/job-a-001-embeddings.npy
kubectl -n mlops exec data-loader -- cat /tmp/job-b-001-embeddings.npy > outputs/job-b-001-embeddings.npy

kubectl -n mlops delete pod data-loader --wait=false

echo "Saved outputs/job-a-001-embeddings.npy and outputs/job-b-001-embeddings.npy"

python3 - <<'EOF'
import numpy as np
for name in ("job-a-001", "job-b-001"):
    a = np.load(f"outputs/{name}-embeddings.npy")
    print(f"{name}: shape={a.shape} dtype={a.dtype}")
EOF
