"""
DAG hidrodatos_diario · Laboratorio No. 3 · versión del equipo (Apache Airflow 2.11)

Parte del DAG de referencia del curso (recursos/04_codigo_base/dags/hidrodatos_diario.py, cuaderno pág. 19) y del
diseño de la Actividad 3.1 (actividades/sesion_3/actividad_3_1/diseno_dag.yaml). Ajustes del equipo:

  1. Las 4 extracciones del diseño (incluye extraer_activos, F2) en paralelo; tiempo máximo por tarea
     (execution_timeout) según la Actividad 3.1.
  2. Errores no recuperables (cambio de esquema, lote retenido por calidad) fallan sin gastar los 3 reintentos.
  3. reporte_calidad corre aunque falle una tarea anterior (trigger_rule all_done): el lote retenido también
     tiene su reporte de calidad.
  4. Nueva tarea final monitorear_ejecucion (all_done): métricas de volumen, frescura, duración, rechazo y
     errores, con umbral y alerta; deja la ejecución en falla si alguna tarea falló.
  5. Linaje operativo: cada tarea declara sus entradas y salidas (inlets/outlets) como Datasets de Airflow.
  6. Parámetros: 'fecha' (reprocesar un día sin mover la marca de agua; un backfill la toma de la fecha lógica)
     y 'archivo_activos' (archivo de F2; simulación de la falla 2).
  7. max_active_runs=1: dos ejecuciones no escriben a la vez en las mismas tablas.
  8. on_retry_callback: aviso (advertencia) en cada reintento, antes de la falla definitiva.
  9. start_date 2026-10-01 (referencia: 2026-11-01) para poder reprocesar con backfill los datos de octubre.

Instalación y arranque: laboratorios/lab3_orquestacion/airflow/ (Airflow en WSL2 + Ubuntu).
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # carpeta pipeline/ (etl_hidrodatos.py)

from airflow import DAG
from airflow.datasets import Dataset
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from etl_hidrodatos import (alerta_falla, aviso_reintento, cargar_silver, construir_gold, extraer_activos, extraer_api,
                            extraer_geo, extraer_ordenes, monitorear_ejecucion, reporte_calidad, validar_calidad)


def pg(esquema, tabla):
    """Dataset de una tabla de la base hidrodatos (formato postgres://host:puerto/base/esquema/tabla)."""
    return Dataset(f"postgres://localhost:5432/hidrodatos/{esquema}/{tabla}")


F1 = pg("mant", "ordenes_trabajo")
F2 = Dataset("file:///recursos/01_datasets/F2_activos/activos_catalogo.csv")
F3 = Dataset("http://localhost:8000/lecturas")
F4 = Dataset("file:///recursos/01_datasets/F4_estaciones/estaciones.gpkg")
F5 = Dataset("file:///recursos/01_datasets/F5_subcuencas/subcuencas.shp")
SILVER = [pg("silver", t) for t in ("ordenes_trabajo", "activos", "lecturas", "estaciones", "subcuencas")]

# task_id: (inlets, outlets, tiempo máximo en minutos · Actividad 3.1)
TAREAS = {
    extraer_ordenes: ([F1], [pg("bronze", "ordenes_trabajo")], 10),
    extraer_activos: ([F2], [pg("bronze", "activos_catalogo")], 5),
    extraer_api: ([F3], [pg("bronze", "lecturas_api")], 15),
    extraer_geo: ([F4, F5], [pg("bronze", "estaciones"), pg("bronze", "subcuencas")], 5),
    validar_calidad: ([pg("bronze", "lecturas_api"), pg("bronze", "estaciones")],
                      [pg("silver", "stg_lecturas_validas"), pg("quarantine", "lecturas_rechazadas"),
                       pg("etl_control", "metricas_calidad")], 10),
    cargar_silver: ([pg("bronze", "ordenes_trabajo"), pg("bronze", "activos_catalogo"),
                     pg("silver", "stg_lecturas_validas"), pg("bronze", "estaciones"), pg("bronze", "subcuencas")],
                    SILVER, 10),
    construir_gold: (SILVER, [pg("gold", "disponibilidad_activos_diaria"), pg("gold", "lluvia_subcuenca_diaria")], 10),
    reporte_calidad: ([pg("etl_control", "metricas_calidad")], [pg("etl_control", "reporte_calidad")], 5),
    monitorear_ejecucion: ([pg("etl_control", "auditoria_ejecucion")],
                           [pg("etl_control", "metricas_ejecucion"), pg("etl_control", "alertas")], 5),
}

default_args = {
    "owner": "equipo_datos",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": alerta_falla,
    "on_retry_callback": aviso_reintento,
}

with DAG(
    dag_id="hidrodatos_diario",
    start_date=datetime(2026, 10, 1),     # ajuste: permite backfill del histórico de octubre (catchup=False)
    schedule="0 5 * * *",          # todos los días a las 05:00 (zona horaria America/Panama, ver airflow/entorno.sh)
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "fecha": Param(None, type=["null", "string"], format="date",
                       description="Reprocesar solo este día (AAAA-MM-DD). Vacío = carga incremental normal."),
        "archivo_activos": Param("activos_catalogo.csv", type="string",
                                 description="Archivo de F2 en recursos/01_datasets/F2_activos (falla 2: "
                                             "activos_catalogo_v2_esquema_cambiado.csv)."),
    },
    tags=["curso11", "etl", "hidrodatos"],
    description="Pipeline Bronze → Silver → Gold del caso HidroDatos con calidad, auditoría y monitoreo",
    doc_md=__doc__,
) as dag:
    tareas = {}
    for f, (entradas, salidas, minutos) in TAREAS.items():
        extra = {}
        if f is construir_gold:
            extra["op_kwargs"] = {"desde": None, "hasta": None}     # rango según los datos de la ejecución
        if f in (reporte_calidad, monitorear_ejecucion):
            extra["trigger_rule"] = TriggerRule.ALL_DONE
        if f is monitorear_ejecucion:
            extra["retries"] = 0
            extra["on_failure_callback"] = None                       # sus alertas ya salieron por métrica
        tareas[f.__name__] = PythonOperator(task_id=f.__name__, python_callable=f, inlets=entradas, outlets=salidas,
                                            execution_timeout=timedelta(minutes=minutos), **extra)

    extracciones = [tareas["extraer_ordenes"], tareas["extraer_activos"], tareas["extraer_api"], tareas["extraer_geo"]]
    extracciones >> tareas["validar_calidad"] >> tareas["cargar_silver"] >> tareas["construir_gold"] \
        >> tareas["reporte_calidad"] >> tareas["monitorear_ejecucion"]
