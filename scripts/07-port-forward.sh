#!/usr/bin/env bash
# Expose the UIs locally:
#   Airflow  -> http://localhost:8080  (admin / admin)
#   MinIO    -> http://localhost:9001  (minioadmin / minioadmin123)
set -euo pipefail

kubectl -n mlops port-forward svc/airflow-api-server 8080:8080 &
kubectl -n mlops port-forward svc/minio-console 9001:9090 &
echo "Airflow UI: http://localhost:8080   MinIO console: http://localhost:9001"
echo "Ctrl-C to stop both."
wait
