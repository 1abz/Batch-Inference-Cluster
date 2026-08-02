FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py entrypoint.sh ./
RUN chmod +x entrypoint.sh

# Run as non-root; the pod also sets automountServiceAccountToken=false via
# its ServiceAccount, so a compromised worker has neither root nor k8s API.
RUN useradd --uid 10001 --no-create-home worker
USER 10001

ENTRYPOINT ["./entrypoint.sh"]
