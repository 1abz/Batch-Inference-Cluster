#!/usr/bin/env bash
# Start a Minikube cluster sized for Airflow + MinIO + a handful of worker pods.
set -euo pipefail

echo "Starting Docker Desktop..."
open -a Docker
echo "Docker opened"

minikube start \
  --cpus=4 \
  --memory=5734mb \
  --disk-size=20g \
  --driver=docker \
  --kubernetes-version=stable

kubectl config use-context minikube
echo "Minikube is up:"
kubectl get nodes
