"""Batch_inference — one worker pod per job spec.

Job specs come from the Airflow Variable `batch_jobs` (a JSON list) if set,
otherwise from the jobs.json file shipped alongside this DAG. Each spec is:

    {
      "job_id":             unique id, becomes the task id and pod name,
      "config_path":        job_config YAML on the shared PVC (/data/...),
      "bucket":             the MinIO bucket this job reads from / writes to,
      "credentials_secret": k8s Secret holding creds scoped to that bucket
    }

Isolation model: the DAG mounts *only* the secret named in the spec into the
pod, and that secret's MinIO user is policy-restricted to the one bucket, so
a team-a job physically cannot touch team-b data.

Scheduling model: with KubernetesExecutor each task instance is itself a pod;
that pod then launches the worker pod via KubernetesPodOperator and streams
its logs. Tasks have no inter-dependencies, so Airflow fans them out in
parallel, bounded by `max_active_tasks` here and the executor's pod-creation
batch size.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

NAMESPACE = "mlops"
WORKER_IMAGE = "helical-worker:0.1"  # built into Minikube's docker daemon; never pulled
MINIO_ENDPOINT = "minio.mlops.svc.cluster.local:9000"

log = logging.getLogger(__name__)


def load_job_specs() -> list[dict]:
    """Airflow Variable overrides the file, so ops can re-point jobs without a deploy."""
    raw = Variable.get("batch_jobs", default_var=None)
    if raw:
        return json.loads(raw)
    with open(Path(__file__).parent / "jobs.json", encoding="utf-8") as fh:
        return json.load(fh)


def sla_miss_alert(dag, task_list, blocking_task_list, slas, blocking_tis):
    # Local demo: log it. In production this would page (Slack/PagerDuty hook).
    log.error("SLA MISS in dag=%s tasks=%s slas=%s", dag.dag_id, task_list, slas)


SHARED_VOLUME = k8s.V1Volume(
    name="shared-data",
    persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
        claim_name="shared-data-pvc"
    ),
)
SHARED_MOUNT = k8s.V1VolumeMount(name="shared-data", mount_path="/data", read_only=True)

WORKER_RESOURCES = k8s.V1ResourceRequirements(
    requests={"cpu": "100m", "memory": "256Mi"},
    limits={"cpu": "500m", "memory": "512Mi"},
)

default_args = {
    "owner": "platform",
    "retries": 2,                       # DAG-level retry policy
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "sla": timedelta(minutes=15),       # per-task SLA; misses hit sla_miss_alert
}

with DAG(
    dag_id="batch_inference",
    description="Fan-out batch inference: one k8s worker pod per job spec",
    start_date=datetime(2026, 1, 1),
    schedule=None,                # triggered manually / via API for the demo
    catchup=False,
    max_active_tasks=4,           # bound parallel worker pods on a small cluster
    default_args=default_args,
    sla_miss_callback=sla_miss_alert,
    tags=["helical", "batch-inference"],
) as dag:

    for spec in load_job_specs():
        KubernetesPodOperator(
            task_id=f"run_{spec['job_id']}",
            name=f"worker-{spec['job_id']}",
            namespace=NAMESPACE,
            image=WORKER_IMAGE,
            image_pull_policy="Never",          # image lives in minikube's daemon
            service_account_name="worker-sa",   # zero k8s API privileges
            env_vars={
                "CONFIG_PATH": spec["config_path"],
                "MINIO_ENDPOINT": MINIO_ENDPOINT,
                "MINIO_BUCKET": spec["bucket"],
                "OUTPUT_PREFIX": "outputs",
            },
            # Only the designated team's credentials enter the pod:
            env_from=[
                k8s.V1EnvFromSource(
                    secret_ref=k8s.V1SecretEnvSource(name=spec["credentials_secret"])
                )
            ],
            volumes=[SHARED_VOLUME],
            volume_mounts=[SHARED_MOUNT],
            container_resources=WORKER_RESOURCES,
            startup_timeout_seconds=300,
            get_logs=True,                      # stream worker stdout into task log
            on_finish_action="delete_pod",      # keep the namespace tidy
        )
