#!/usr/bin/env bash
# Variables de entorno de Airflow para el caso HidroDatos (se carga con: source entorno.sh).
# No contiene secretos: la conexión a PostgreSQL se toma de pipeline/.env (que no se sube a Git).
AQUI_AF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export REPO_HIDRODATOS="$(cd "$AQUI_AF/../../.." && pwd)"
export PATH="$HOME/.local/bin:$PATH"
source "$HOME/airflow-venv/bin/activate"

export TZ="America/Panama"                                    # misma hora que Windows y PostgreSQL
export AIRFLOW_HOME="$HOME/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$REPO_HIDRODATOS/pipeline/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor                  # las 4 extracciones corren en paralelo
export AIRFLOW__CORE__DEFAULT_TIMEZONE="America/Panama"       # "0 5 * * *" = 05:00 hora de Panamá
export AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE="America/Panama"
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8080
export AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False
export AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL=30
export AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=120               # importar pandas/geopandas desde /mnt/c es lento

# Base de metadatos de Airflow: misma instancia PostgreSQL, base separada "airflow_meta"
PG_URL_HIDRODATOS="$(grep -E '^PG_URL=' "$REPO_HIDRODATOS/pipeline/.env" | cut -d= -f2-)"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${PG_URL_HIDRODATOS%/*}/airflow_meta"
unset PG_URL_HIDRODATOS
