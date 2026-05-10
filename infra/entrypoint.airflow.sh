#!/usr/bin/env bash
set -euo pipefail

echo "[airflow-entrypoint] Waiting for PostgreSQL..."
until python -c "
import psycopg2, os, sys
try:
    psycopg2.connect(
        host=os.environ['POSTGRES_HOST'],
        port=os.environ['POSTGRES_PORT'],
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD'],
    )
    sys.exit(0)
except Exception:
    sys.exit(1)
"; do
    echo "[airflow-entrypoint] PostgreSQL not ready, retrying in 3s..."
    sleep 3
done
echo "[airflow-entrypoint] PostgreSQL is ready."

echo "[airflow-entrypoint] Initialising Airflow database..."
airflow db migrate

echo "[airflow-entrypoint] Creating admin user (if not exists)..."
airflow users create \
    --username "${_AIRFLOW_WWW_USER_USERNAME:-admin}" \
    --password "${_AIRFLOW_WWW_USER_PASSWORD:-admin}" \
    --firstname "${_AIRFLOW_WWW_USER_FIRSTNAME:-LedgerFlow}" \
    --lastname "${_AIRFLOW_WWW_USER_LASTNAME:-Admin}" \
    --email "${_AIRFLOW_WWW_USER_EMAIL:-admin@ledgerflow.local}" \
    --role "${_AIRFLOW_WWW_USER_ROLE:-Admin}" 2>/dev/null || true

echo "[airflow-entrypoint] Starting Airflow scheduler in background..."
airflow scheduler &
SCHEDULER_PID=$!

echo "[airflow-entrypoint] Starting Airflow webserver..."
exec airflow webserver --port 8080
