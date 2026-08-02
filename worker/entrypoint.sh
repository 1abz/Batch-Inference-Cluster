#!/bin/sh
# Worker entrypoint. Kept as a separate script (rather than a bare CMD) so
# pre-flight checks / signal handling can be added without rebuilding callers.
set -eu

echo "[entrypoint] starting worker (config: ${CONFIG_PATH:-<unset>})"
exec python /app/worker.py "$@"
