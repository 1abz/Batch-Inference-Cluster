# Batch Inference Cluster on Minikube + Airflow 

A local MLOps pipeline: Airflow (KubernetesExecutor) schedules batch-inference
jobs as Kubernetes pods on Minikube. Each worker reads a job config from a
shared PVC, pulls an input CSV from its designated MinIO bucket, runs a mocked
model, and writes a `(n_rows, 512)` float32 `.npy` back to MinIO. Bucket access
is isolated per team via MinIO IAM policies — a team-a worker cannot touch
team-b data.

```
                       ┌──────────────────────── mlops namespace ────────────────────────┐
  you ── port-forward ─┤  Airflow api-server/scheduler (KubernetesExecutor)              │
                       │        │ launches one executor pod per task                     │
                       │        ▼                                                        │
                       │  KubernetesPodOperator ──► worker pod (helical-worker:0.1)      │
                       │        mounts: shared-data-pvc (/data/configs/*.yaml, RO)       │
                       │        env:    ONLY that job's bucket-scoped MinIO secret       │
                       │        ▼                                                        │
                       │  MinIO ── buckets: team-a, team-b (policy-isolated users)       │
                       │        inputs/records_*.csv  ─►  outputs/<job_id>/embeddings.npy│
                       └─────────────────────────────────────────────────────────────────┘
```

## Prerequisites

* Docker, Minikube ≥ 1.32, kubectl, Helm ≥ 3.12
* ~4 CPUs / 5.7 GiB free for the Minikube VM

## Quick start

Run the numbered scripts in order (each is idempotent and safe to re-run):

```bash
scripts/00-start-minikube.sh      # minikube start --cpus=4 --memory=5734mb --disk-size=20g
scripts/01-bootstrap-k8s.sh       # namespace, RBAC, PVC, per-team secrets
scripts/02-deploy-minio.sh        # helm install minio  (2 buckets + scoped users)
scripts/03-deploy-airflow.sh      # helm install airflow (KubernetesExecutor)
scripts/04-build-worker-image.sh  # docker build inside minikube's daemon
scripts/05-load-sample-data.sh    # configs -> PVC, CSVs -> buckets (+isolation check)
scripts/06-sync-dags.sh           # copy dags/ into the DAGs PVC
scripts/08-trigger-and-verify.sh  # unpause + trigger the DAG, poll, list .npy outputs
                                   # (07-port-forward.sh runs in a separate terminal — see below)
scripts/09-fetch-outputs.sh       # pull the .npy files down to outputs/ and print their shape
```

Or run the whole sequence (00 → 09, with `07-port-forward.sh` backgrounded
in between) in one shot with `scripts/run-all.sh`.

For the UIs, in a separate terminal:

```bash
scripts/07-port-forward.sh
# Airflow: http://localhost:8080   (admin / admin)
# MinIO:   http://localhost:9001   (minioadmin / minioadmin123)
```

Expected end state: DAG run `batch_inference` is green with two tasks
(`run_job-a-001`, `run_job-b-001`), and MinIO contains
`team-a/outputs/job-a-001/embeddings.npy` (shape 10×512) and
`team-b/outputs/job-b-001/embeddings.npy` (shape 25×512).

## Repository layout

| Path           | Contents                                                                    |
|----------------|-----------------------------------------------------------------------------|
| `k8s/`         | namespace, RBAC, PVC, secrets, data-loader pod, Airflow & MinIO Helm values |
| `dags/`        | `batch_inference_dag.py` + `jobs.json` (job spec list)                      |
| `worker/`      | `Dockerfile`, `entrypoint.sh`, `worker.py`, pinned requirements             |
| `scripts/`     | numbered bootstrap → teardown helpers                                       |
| `config/`      | per-job `job_config` YAMLs (staged onto the shared PVC)                     |
| `sample-data/` | input CSVs (staged into the team buckets)                                   |
| `outputs/`     | sample artifacts captured from a local run (optional)                       |

## How it works

**Job specs.** The DAG reads a JSON list from the Airflow Variable
`batch_jobs` if set, else from `dags/jobs.json`. Each spec names a config
file on the PVC, a target bucket, and the k8s Secret holding credentials for
that bucket. To add a job: add a spec + config YAML + input CSV — no DAG code
changes.

**Scheduling.** With KubernetesExecutor every task instance runs as its own
short-lived pod; each task is a `KubernetesPodOperator` that launches the
worker pod, streams its logs into the Airflow task log, and deletes it on
completion. Tasks are independent, so runs fan out in parallel, capped by
`max_active_tasks=4` and bounded per-pod CPU/memory requests+limits.

**Worker contract.** The worker receives `CONFIG_PATH`, MinIO endpoint,
bucket, and credentials via env; reads the CSV in `batch_size` chunks
(mocking model batches), emits `np.random` vectors of shape `(n_rows, 512)`
as float32, and uploads to `outputs/<job_id>/embeddings.npy`. Non-zero exit
on any failure so Airflow's retry policy kicks in.

**Bucket isolation.** The Bitnami MinIO chart provisions two buckets
and two users, each bound to an IAM policy allowing exactly one bucket
(`k8s/minio-values.yaml`). Matching k8s Secrets (`k8s/secrets.yaml`) are
injected per job via `env_from`, so isolation is enforced server-side.
`scripts/05-load-sample-data.sh` proves it live: listing `team-b` with
`team-a` credentials fails with access denied.

## Observability

**Airflow UI** — `scripts/07-port-forward.sh`, then [http://localhost:8080](http://localhost:8080/) (admin/admin). Grid view shows per-task state, logs, and retry attempts.

**MinIO Console** — `scripts/07-port-forward.sh`, then [http://localhost:9001](http://localhost:9001/) (minioadmin/minioadmin123). Use it to inspect buckets, objects, and upload/download activity.

**Logs from a specific worker pod** with kubectl while a task runs:

```bash
kubectl -n mlops get pods                          # find worker-job-a-001-*
kubectl -n mlops logs -f <worker-pod-name>         # live worker stdout
kubectl -n mlops logs <pod> --previous             # a crashed attempt
kubectl -n mlops describe pod <pod>                # scheduling / image / OOM events
```

Worker pods are deleted after completion (`on_finish_action="delete_pod"`),
but their full stdout is captured into the Airflow task log (`get_logs=True`)
and persisted on the logs PVC, so post-mortems don't need the pod. To keep
failed pods around while debugging, switch to
`on_finish_action="keep_pod"` temporarily.

**Retries & timeouts** — DAG `default_args` set `retries=2` with exponential
backoff, and a 30-minute `execution_timeout` per task. A runaway task fails
outright once it hits the timeout, letting the retry policy take over
instead of leaving it to run indefinitely.

## Design decisions & trade-offs

* **DAG distribution: PVC + `kubectl cp`** instead of git-sync. git-sync is
  the production answer, but it needs a reachable repo; the PVC keeps the
  local edit loop fast and dependency-free. `scripts/06-sync-dags.sh` is the
  one command to re-run after DAG edits.
* **"PVC backed by MinIO"**: MinIO is object storage; a filesystem PV over it
  requires an S3 CSI driver (csi-s3 / mountpoint-s3), which adds a fragile
  moving part to a local demo without changing the architecture. Instead the
  shared PVC (hostPath-provisioned) carries small config files and is mounted
  by both the loader and every worker, while bulk data flows through MinIO's
  S3 API — the idiomatic split. Swapping the PVC's StorageClass for an S3 CSI
  class later would need no DAG or worker changes.
* **Image delivery**: built straight into Minikube's docker daemon and used
  with `imagePullPolicy: Never` — no registry to run or authenticate against.
* **Security posture**: worker pods run as non-root (UID 10001) under a
  ServiceAccount with no role bindings and `automountServiceAccountToken:
  false`; per-team credentials are the only secrets they ever see. Airflow's
  own RBAC is chart-managed and namespace-scoped.
* **Bounded resources**: every pod (Airflow control plane, MinIO, workers,
  loader) declares requests and limits so the stack fits a 5.7 GiB VM and a
  runaway worker can't starve the scheduler.
* **Known limitation**: plaintext demo credentials in `k8s/secrets.yaml` /
  Helm values; production would use ExternalSecrets or sealed-secrets.

## Troubleshooting

| Symptom | Check |
|---|---|
| DAG missing in UI | `kubectl -n mlops exec <scheduler> -- airflow dags list-import-errors` |
| Worker `ErrImageNeverPull` | re-run `scripts/04-build-worker-image.sh` (image must exist in minikube's daemon) |
| DAG *run* stuck in `queued` with no task instances | `airflow dags list` — DAGs start paused, so a manual trigger against a paused DAG never gets past `queued`; run `airflow dags unpause batch_inference` (now also done automatically by `scripts/08-trigger-and-verify.sh`) |
| Task instance stuck in `queued` | `kubectl -n mlops get events --sort-by=.lastTimestamp` — usually insufficient CPU/memory |
| `scripts/09-fetch-outputs.sh` fails with exit 127 | `kubectl cp` shells out to `tar` inside the container, and `minio/mc:latest` doesn't ship one — the script instead streams files out via `kubectl exec ... cat > file` |
| MinIO auth errors | secrets in `k8s/secrets.yaml` must match users in `k8s/minio-values.yaml` |
| Helm install timeout | `kubectl -n mlops get pods` + `describe` the pending pod; often image pulls on first run |

## Teardown

```bash
scripts/10-teardown.sh   # uninstall charts + delete namespace
minikube delete          # or remove the VM entirely
```
