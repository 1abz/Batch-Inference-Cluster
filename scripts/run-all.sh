#!/usr/bin/env bash
# Run scripts 00-09 in order. 07-port-forward.sh is launched in the
# background (it never exits on its own) so the rest of the sequence
# can continue; it's killed again once everything else finishes.
set -euo pipefail
cd "$(dirname "$0")"

./00-start-minikube.sh
./01-bootstrap-k8s.sh
./02-deploy-minio.sh
./03-deploy-airflow.sh
./04-build-worker-image.sh
./05-load-sample-data.sh
./06-sync-dags.sh

./07-port-forward.sh &
PORT_FORWARD_PID=$!
trap 'kill "$PORT_FORWARD_PID" 2>/dev/null || true' EXIT
sleep 2 # give the port-forwards a moment to come up

./08-trigger-and-verify.sh
./09-fetch-outputs.sh
