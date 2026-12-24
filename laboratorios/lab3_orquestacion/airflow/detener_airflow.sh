#!/usr/bin/env bash
# Detiene el servidor web, el planificador y la API simulada iniciados con iniciar_airflow.sh.
#   bash laboratorios/lab3_orquestacion/airflow/detener_airflow.sh [api|scheduler|webserver]
source "$(dirname "${BASH_SOURCE[0]}")/entorno.sh"
LOGS="$AIRFLOW_HOME/procesos"
for nombre in ${1:-webserver scheduler api}; do
    if [ -f "$LOGS/$nombre.pid" ] && kill "$(cat "$LOGS/$nombre.pid")" 2>/dev/null; then
        echo "$nombre detenido"; rm -f "$LOGS/$nombre.pid"
    else
        echo "$nombre no estaba corriendo"
    fi
done
