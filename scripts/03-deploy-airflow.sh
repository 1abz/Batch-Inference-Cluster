#!/usr/bin/env bash
# Airflow via the official chart with KubernetesExecutor.
set -euo pipefail
cd "$(dirname "$0")/.."

helm repo add apache-airflow https://airflow.apache.org >/dev/null
helm repo update >/dev/null

helm upgrade --install airflow apache-airflow/airflow \
  --namespace mlops \
  -f k8s/airflow-values.yaml \
  --wait --timeout 5m

kubectl -n mlops get pods -l release=airflow
echo "Airflow ready. UI: scripts/07-port-forward.sh then http://localhost:8080 (admin/admin)"
