#!/usr/bin/env bash
# Trigger the DAG from the CLI and verify the .npy outputs landed in MinIO.
set -euo pipefail

SCHEDULER_POD=$(kubectl -n mlops get pod -l component=scheduler -o jsonpath='{.items[0].metadata.name}')

# DAGs start paused; a manual trigger against a paused DAG just creates a
# run that sits in "queued" forever since the scheduler skips paused DAGs.
kubectl -n mlops exec "${SCHEDULER_POD}" -- airflow dags unpause batch_inference

RUN_ID="manual_$(date +%s)"
kubectl -n mlops exec "${SCHEDULER_POD}" -- airflow dags trigger batch_inference --run-id "${RUN_ID}"
echo "Triggered run ${RUN_ID}. Watching task states (Ctrl-C when done)..."

for _ in $(seq 1 60); do
  sleep 10
  STATE=$(kubectl -n mlops exec "${SCHEDULER_POD}" -- \
    airflow dags list-runs batch_inference -o plain 2>/dev/null | grep "${RUN_ID}" || true)
  echo "${STATE}"
  echo "${STATE}" | grep -qE "success|failed" && break
done

echo "--- verifying outputs in MinIO ---"
kubectl apply -f "$(dirname "$0")/../k8s/data-loader-pod.yaml"
kubectl -n mlops wait --for=condition=Ready pod/data-loader --timeout=120s
kubectl -n mlops exec data-loader -- sh -c '
  mc alias set team-a http://minio:9000 team-a-user team-a-supersecret
  mc alias set team-b http://minio:9000 team-b-user team-b-supersecret
  echo "team-a outputs:"; mc ls -r team-a/team-a/outputs/
  echo "team-b outputs:"; mc ls -r team-b/team-b/outputs/
'
kubectl -n mlops delete pod data-loader --wait=false
