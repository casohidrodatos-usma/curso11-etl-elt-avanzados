"""
DAG de referencia del caso HidroDatos · Laboratorio No. 3 (Apache Airflow 2.4 o superior)

Copie esta carpeta y etl_hidrodatos.py a la carpeta de DAGs de su instalación de Airflow
(o agregue 04_codigo_base al PYTHONPATH). Las funciones reciben el contexto de Airflow,
por lo que todas las tareas de una ejecución comparten el mismo run_id.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl_hidrodatos import (alerta_falla, cargar_silver, construir_gold, extraer_activos, extraer_api,
                            extraer_geo, extraer_ordenes, reporte_calidad, validar_calidad)

default_args = {
    "owner": "equipo_datos",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": alerta_falla,
}

with DAG(
    dag_id="hidrodatos_diario",
    start_date=datetime(2026, 11, 1),
    schedule="0 5 * * *",          # todos los días a las 05:00
    catchup=False,
    default_args=default_args,
    tags=["curso11", "etl", "hidrodatos"],
    description="Pipeline Bronze → Silver → Gold del caso HidroDatos",
) as dag:
    tareas = {f.__name__: PythonOperator(task_id=f.__name__, python_callable=f)
              for f in (extraer_ordenes, extraer_activos, extraer_api, extraer_geo,
                        validar_calidad, cargar_silver, construir_gold, reporte_calidad)}

    extracciones = [tareas["extraer_ordenes"], tareas["extraer_activos"], tareas["extraer_api"], tareas["extraer_geo"]]
    extracciones >> tareas["validar_calidad"] >> tareas["cargar_silver"] >> tareas["construir_gold"] >> tareas["reporte_calidad"]
