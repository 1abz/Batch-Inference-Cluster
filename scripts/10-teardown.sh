#!/usr/bin/env bash
# Remove everything, or nuke the whole VM with `minikube delete`.
set -euo pipefail
helm -n mlops uninstall airflow || true
helm -n mlops uninstall minio || true
kubectl delete namespace mlops || true
echo "Done. (Or run: minikube delete)"
