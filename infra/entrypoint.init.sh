#!/usr/bin/env bash
set -euo pipefail

API_BASE="${API_BASE_URL:-http://ledgerflow-api:8000}"
LOCUST_USERS="${LOCUST_USERS:-50}"
LOCUST_SPAWN_RATE="${LOCUST_SPAWN_RATE:-10}"
LOCUST_RUN_TIME="${LOCUST_RUN_TIME:-30s}"

echo "[init] Waiting for API to be ready at ${API_BASE}..."
for i in $(seq 1 60); do
    if curl -sf "${API_BASE}/health" > /dev/null 2>&1; then
        echo "[init] API is ready."
        break
    fi
    echo "[init] Attempt $i/60 — API not ready, waiting..."
    sleep 5
done

echo "[init] Running synthetic data generation..."
SETTLEMENT_DIR=/app/settlement_files python /app/scripts/generate_data.py

echo "[init] Data generation complete. Running Locust smoke test..."
locust \
    -f /app/scripts/locust_load_test.py \
    --headless \
    --users "${LOCUST_USERS}" \
    --spawn-rate "${LOCUST_SPAWN_RATE}" \
    --run-time "${LOCUST_RUN_TIME}" \
    --host "${API_BASE}" \
    --csv /app/locust_results \
    --html /app/locust_report.html \
    --exit-code-on-error 0 \
    2>&1 | tee /app/locust_output.txt

echo "[init] Locust results summary:"
if [ -f /app/locust_results_stats.csv ]; then
    cat /app/locust_results_stats.csv
fi

echo "[init] Init container complete."
