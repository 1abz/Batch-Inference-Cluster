#!/usr/bin/env bash
# Build the worker image directly inside Minikube's docker daemon so pods can
# use it with imagePullPolicy=Never (no registry needed).
set -euo pipefail
cd "$(dirname "$0")/.."

eval "$(minikube docker-env)"
docker build -t helical-worker:0.1 worker/
docker image ls helical-worker
