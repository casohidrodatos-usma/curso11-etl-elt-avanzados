#!/usr/bin/env bash
# Instala Apache Airflow 2.11.2 en WSL2 + Ubuntu 24.04 (Python 3.12) con las restricciones oficiales y las
# librerías del pipeline, crea la base de metadatos y el usuario administrador. Se ejecuta una sola vez:
#   bash laboratorios/lab3_orquestacion/airflow/instalar_airflow.sh
# Requisitos previos (Windows): wsl --install -d Ubuntu-24.04 y %USERPROFILE%\.wslconfig con networkingMode=mirrored
# (así Ubuntu llega a PostgreSQL y a la API en localhost). No requiere sudo: Python se gestiona con uv.
set -euo pipefail
AIRFLOW_VERSION=2.11.2
PY=3.12

command -v uv >/dev/null || [ -x "$HOME/.local/bin/uv" ] || curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
[ -d "$HOME/airflow-venv" ] || uv venv "$HOME/airflow-venv" --python "$PY"
source "$HOME/airflow-venv/bin/activate"
RESTR="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt"
uv pip install "apache-airflow[postgres]==${AIRFLOW_VERSION}" "geopandas>=1.0" pyogrio "shapely>=2.0" \
    "pandera>=0.20" "geoalchemy2>=0.14" python-dotenv pyyaml --constraint "$RESTR"

source "$(dirname "${BASH_SOURCE[0]}")/entorno.sh"
mkdir -p "$AIRFLOW_HOME"

# Base de metadatos (si no existe) en la misma instancia de PostgreSQL
python - <<'EOF'
import os
from sqlalchemy import create_engine, text
url = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].rsplit("/", 1)[0] + "/postgres"
with create_engine(url, isolation_level="AUTOCOMMIT").connect() as cx:
    if not cx.execute(text("SELECT 1 FROM pg_database WHERE datname = 'airflow_meta'")).scalar():
        cx.execute(text("CREATE DATABASE airflow_meta"))
        print("Base airflow_meta creada")
EOF
airflow db migrate

# Usuario administrador de la interfaz web; la contraseña queda solo en ~/airflow/admin_password.txt
if ! airflow users list 2>/dev/null | grep -q " admin "; then
    CLAVE="$(python -c 'import secrets; print(secrets.token_urlsafe(12))')"
    airflow users create --username admin --password "$CLAVE" --role Admin \
        --firstname Equipo --lastname HidroDatos --email admin@example.org
    umask 077; echo "$CLAVE" > "$AIRFLOW_HOME/admin_password.txt"
    echo "Usuario: admin · contraseña en ~/airflow/admin_password.txt"
fi
airflow version
