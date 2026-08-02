#!/usr/bin/env bash
# Copy dags/ into the DAGs PVC via the dag-processor pod. Re-run after every DAG
# edit; the scheduler picks changes up within ~30s.
# (Production would use git-sync — see README "Design decisions".)
set -euo pipefail
cd "$(dirname "$0")/.."

DAG_POD=$(kubectl -n mlops get pod -l component=dag-processor -o jsonpath='{.items[0].metadata.name}')
kubectl -n mlops cp dags/batch_inference_dag.py "${DAG_POD}:/opt/airflow/dags/batch_inference_dag.py" -c dag-processor
kubectl -n mlops cp dags/jobs.json              "${DAG_POD}:/opt/airflow/dags/jobs.json" -c dag-processor
kubectl -n mlops delete pod "${DAG_POD}" --wait=true
kubectl -n mlops wait --for=condition=Ready pod -l component=dag-processor --timeout=180s


echo "DAGs synced to ${DAG_POD}. Waiting for parse..."
sleep 30

SCHEDULER_POD=$(kubectl -n mlops get pod -l component=scheduler -o jsonpath='{.items[0].metadata.name}')
kubectl -n mlops exec "${SCHEDULER_POD}" -c scheduler -- airflow dags list | grep batch_inference || {
  echo "DAG not parsed yet — check: kubectl -n mlops exec ${SCHEDULER_POD} -- airflow dags list-import-errors"
  exit 1
}

echo "DAGs synced to ${SCHEDULER_POD}. Waiting for parse..."
sleep 80
kubectl -n mlops exec "${SCHEDULER_POD}" -- airflow dags list | grep batch_inference || {
  echo "DAG not parsed yet — check: kubectl -n mlops exec ${SCHEDULER_POD} -- airflow dags list-import-errors"
  exit 1
}
