#!/usr/bin/env bash
# Stage the demo data:
#   * job config YAMLs        -> shared PVC at /data/configs/
#   * input CSVs              -> their designated MinIO buckets
# Uses a throwaway pod (k8s/data-loader-pod.yaml) that mounts the PVC and
# ships the `mc` client. Uploads use each team's *scoped* credentials, which
# doubles as a live check that the bucket policies work.
set -euo pipefail
cd "$(dirname "$0")/.."

kubectl apply -f k8s/data-loader-pod.yaml
kubectl -n mlops wait --for=condition=Ready pod/data-loader --timeout=120s

# Configs onto the PVC
kubectl -n mlops exec data-loader -- mkdir -p /data/configs
kubectl -n mlops exec -i data-loader -- sh -c 'cat > /data/configs/job_a.yaml' < config/job_a.yaml
kubectl -n mlops exec -i data-loader -- sh -c 'cat > /data/configs/job_b.yaml' < config/job_b.yaml

# CSVs into MinIO, one bucket per team, using that team's credentials
kubectl -n mlops exec -i data-loader -- sh -c 'cat > /tmp/records_a.csv' < sample-data/records_a.csv
kubectl -n mlops exec -i data-loader -- sh -c 'cat > /tmp/records_b.csv' < sample-data/records_b.csv

kubectl -n mlops exec data-loader -- sh -c '
  set -e
  mc alias set team-a http://minio:9000 team-a-user team-a-supersecret
  mc alias set team-b http://minio:9000 team-b-user team-b-supersecret
  mc cp /tmp/records_a.csv team-a/team-a/inputs/records_a.csv
  mc cp /tmp/records_b.csv team-b/team-b/inputs/records_b.csv
  echo "--- bucket contents ---"
  mc ls -r team-a/team-a
  mc ls -r team-b/team-b
  echo "--- isolation check: team-a creds must NOT list team-b ---"
  mc ls team-a/team-b && echo "UNEXPECTED: cross-bucket access!" || echo "OK: access denied as intended"
'

kubectl -n mlops delete pod data-loader --wait=false
echo "Sample data loaded."
