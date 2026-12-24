#!/usr/bin/env bash
# Arranca en segundo plano el planificador, el servidor web de Airflow y la API simulada de lecturas (F3).
#   bash laboratorios/lab3_orquestacion/airflow/iniciar_airflow.sh [modo_api]
# modo_api: normal (por defecto), error500, intermitente, lento, negativos, esquema (simulación de fallas).
# Interfaz: http://localhost:8080 (usuario admin; contraseña en ~/airflow/admin_password.txt dentro de Ubuntu).
# PostgreSQL debe estar corriendo en Windows (localhost:5432).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/entorno.sh"
MODO_API="${1:-normal}"
LOGS="$AIRFLOW_HOME/procesos"; mkdir -p "$LOGS"

arrancar() {   # nombre, comando...
    local nombre="$1"; shift
    if [ -f "$LOGS/$nombre.pid" ] && kill -0 "$(cat "$LOGS/$nombre.pid")" 2>/dev/null; then
        echo "$nombre ya está corriendo (pid $(cat "$LOGS/$nombre.pid"))"; return
    fi
    nohup "$@" > "$LOGS/$nombre.log" 2>&1 &
    echo $! > "$LOGS/$nombre.pid"; echo "$nombre iniciado (pid $!) · log: $LOGS/$nombre.log"
}

# API simulada (se reinicia si se pide otro modo)
if [ -f "$LOGS/api.pid" ] && kill -0 "$(cat "$LOGS/api.pid")" 2>/dev/null; then
    if ! grep -q "modo: $MODO_API " "$LOGS/api.log"; then kill "$(cat "$LOGS/api.pid")"; sleep 1; fi
fi
arrancar api python "$REPO_HIDRODATOS/recursos/01_datasets/F3_lecturas_api/api_lecturas_mock.py" --modo "$MODO_API"
arrancar scheduler airflow scheduler
arrancar webserver airflow webserver
sleep 3
curl -s localhost:8000/salud && echo
