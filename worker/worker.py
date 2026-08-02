"""Mock batch-inference worker.

Contract
--------
Input (via environment, injected by the KubernetesPodOperator):
    CONFIG_PATH        path to a job_config YAML on the shared PVC
    MINIO_ENDPOINT     host:port of the in-cluster MinIO service
    MINIO_BUCKET       the single bucket this job is allowed to touch
    MINIO_ACCESS_KEY / MINIO_SECRET_KEY
                       per-team credentials (from a k8s Secret) whose MinIO
                       IAM policy is scoped to MINIO_BUCKET only
    OUTPUT_PREFIX      key prefix for results (default: "outputs")

Config file (job_config.yaml):
    job_id:      unique job identifier
    batch_size:  rows per mock inference batch
    model_name:  which model to (pretend to) run
    input_csv:   object key of the input CSV inside MINIO_BUCKET

Output:
    s3://{MINIO_BUCKET}/{OUTPUT_PREFIX}/{job_id}/embeddings.npy
    a float32 array of shape (n_rows, 512)


"""

from __future__ import annotations

import io
import logging
import os
import sys

import numpy as np
import pandas as pd
import yaml
from minio import Minio

EMBED_DIM = 512

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [worker] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger(__name__)


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        log.error("Missing required environment variable: %s", name)
        sys.exit(2)
    return value


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    for key in ("job_id", "batch_size", "model_name", "input_csv"):
        if key not in cfg:
            log.error("Config %s is missing required key %r", path, key)
            sys.exit(2)
    return cfg


def main() -> int:
    config_path = require_env("CONFIG_PATH")
    endpoint = require_env("MINIO_ENDPOINT")
    bucket = require_env("MINIO_BUCKET")
    access_key = require_env("MINIO_ACCESS_KEY")
    secret_key = require_env("MINIO_SECRET_KEY")
    output_prefix = os.environ.get("OUTPUT_PREFIX", "outputs")

    cfg = load_config(config_path)
    job_id = cfg["job_id"]
    batch_size = int(cfg["batch_size"])
    log.info(
        "job_id=%s model=%s bucket=%s input=%s batch_size=%d",
        job_id, cfg["model_name"], bucket, cfg["input_csv"], batch_size,
    )

    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)

    # ---- read input CSV from the (only) bucket we're entitled to ----------
    try:
        response = client.get_object(bucket, cfg["input_csv"])
        try:
            df = pd.read_csv(io.BytesIO(response.read()))
        finally:
            response.close()
            response.release_conn()
    except Exception:
        log.exception("Failed to fetch s3://%s/%s", bucket, cfg["input_csv"])
        return 1

    n_rows = len(df)
    log.info("Loaded %d input records (%d columns)", n_rows, df.shape[1])
    if n_rows == 0:
        log.error("Input CSV is empty — nothing to embed")
        return 1

    # ---- mock inference, batch by batch -----------------------------------
    rng = np.random.default_rng()
    chunks = [
        rng.standard_normal((min(start + batch_size, n_rows) - start, EMBED_DIM)).astype(np.float32)
        for start in range(0, n_rows, batch_size)
    ]
    embeddings = np.concatenate(chunks, axis=0)
    

    # ---- write .npy back to MinIO ------------------------------------------
    buffer = io.BytesIO()
    np.save(buffer, embeddings)
    buffer.seek(0)
    size = buffer.getbuffer().nbytes
    out_key = f"{output_prefix}/{job_id}/embeddings.npy"
    try:
        client.put_object(bucket, out_key, buffer, length=size,
                          content_type="application/octet-stream")
    except Exception:
        log.exception("Failed to upload s3://%s/%s", bucket, out_key)
        return 1

    log.info("DONE job_id=%s wrote s3://%s/%s shape=%s bytes=%d",
             job_id, bucket, out_key, embeddings.shape, size)
    return 0


if __name__ == "__main__":
    sys.exit(main())
