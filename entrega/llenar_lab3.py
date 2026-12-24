"""
Llena las hojas "L3 Ejecuciones", "L3 Métricas", "L3 Fallas", "L3 Runbook" y "Bitácora" del libro del equipo con las
evidencias del Laboratorio No. 3 (laboratorios/lab3_orquestacion/evidencias/). En "L3 Ejecuciones" solo se escriben
inicio, fin, filas y estado: la duración y el % de rechazo los calculan las fórmulas de la plantilla.

Uso:  python entrega/llenar_lab3.py      (después de laboratorios/lab3_orquestacion/evidencias_lab3.py)
"""
import csv
from datetime import datetime
from pathlib import Path

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
EVID = AQUI.parent / "laboratorios" / "lab3_orquestacion" / "evidencias"
CANAL = ("etl_control.alertas + pipeline/logs/alertas.log; Teams (webhook) o correo SMTP si se configuran en "
         "pipeline/.env · al responsable del pipeline (owner equipo_datos)")


def serial(texto):
    """Fecha y hora de PostgreSQL -> número de serie de Excel (para que las fórmulas de duración funcionen)."""
    d = datetime.fromisoformat(texto[:19])
    return round((d - datetime(1899, 12, 30)).total_seconds() / 86400, 8)


def entero(v):
    return int(float(v)) if v not in ("", None) else 0


def main():
    with open(EVID / "registro_ejecuciones.csv", encoding="utf-8") as f:
        reg = list(csv.DictReader(f))
    valores = {}
    for i, r in enumerate(reg[:10]):
        fila = 5 + i
        estado = {"success": "Éxito", "failed": "Falla"}.get(r["estado_airflow"], r["estado_airflow"])
        if r["tareas_con_falla"]:
            estado += (f" tras reintento ({r['tareas_con_falla']})" if estado == "Éxito"
                       else f" ({r['tareas_con_falla']})")
        valores.update({f"B{fila}": r["run_id"], f"C{fila}": serial(r["inicio"]), f"D{fila}": serial(r["fin"]),
                        f"F{fila}": entero(r["leidas"]), f"G{fila}": entero(r["escritas_silver"]),
                        f"H{fila}": entero(r["rechazadas"]), f"J{fila}": estado})
    print("L3 Ejecuciones:", escribir("L3 Ejecuciones", valores))

    print("L3 Métricas:", escribir("L3 Métricas", {
        "B5": "Minutos entre la hora programada (05:00) y el fin de construir_gold en la auditoría; si Gold no se "
              "publicó, Rojo",
        "C5": "Datos del día disponibles antes de las 06:00 (<= 60 min); > 60 min Rojo",
        "D5": "Crítica · " + CANAL,
        "B6": "Lecturas F3 recibidas / días con datos en la ejecución (extraer_api)",
        "C6": "3 500 - 4 200 lecturas/día (contrato); 0 = Amarillo; extracción fallida = Rojo",
        "D6": "Advertencia · " + CANAL,
        "B7": "Desde el inicio de la primera tarea hasta el fin de la última (etl_control.auditoria_ejecucion)",
        "C7": "<= 50 min (ruta crítica de la Act. 3.1) Verde; <= 60 Amarillo; > 60 Rojo",
        "D7": "Advertencia / crítica · " + CANAL,
        "B8": "Lecturas a cuarentena / lecturas validadas en validar_calidad",
        "C8": "<= 2 % (contrato: >= 98 % válidos); si se supera, el lote se retiene y Gold no se publica",
        "D8": "Crítica · " + CANAL + "; avisar al productor F3",
        "B9": "Tareas en failed / upstream_failed y reintentos (Airflow task_instance)",
        "C9": "0 fallas definitivas; un reintento = Amarillo",
        "D9": "on_retry_callback (advertencia) y on_failure_callback (crítica, con enlace al log) · " + CANAL,
    }))

    print("L3 Fallas:", escribir("L3 Fallas", {
        "C5": "extraer_api reintenta 3 veces dentro de la tarea; Airflow la reintenta con espera exponencial (hasta 3); "
              "la marca de agua no avanza y no se pierden lecturas",
        "D5": "Sí: alerta de reintento (advertencia) a las 08:51:17 con el error HTTP 500; Errores de tarea en Amarillo",
        "E5": "≈ 9,6 min (automático): API restablecida 08:52, reintento exitoso 09:00:52",
        "C6": "extraer_activos falla sin reintentar (error no recuperable) e indica las columnas faltantes; las "
              "tareas posteriores no se ejecutan y Gold no se toca",
        "D6": "Sí: alerta crítica a las 09:01:34 (faltan id_activo y tipo); métricas Errores y Frescura en Rojo",
        "E6": "< 1 min: re-ejecución con el archivo correcto (conf archivo_activos), éxito a las 09:02:10",
        "C7": "validar_calidad retiene el lote (69,91 % válidos < 98 %): 1 162 lecturas a cuarentena, sin carga a "
              "Silver ni Gold; el reporte de calidad dice 'Retener el lote'",
        "D7": "Sí: alerta crítica LoteRetenido a las 09:02:40 y Tasa de rechazo 30,09 % en Rojo",
        "E7": "≈ 1 min después de normalizar la API: backfill de 2026-10-20 (09:03:35-09:03:45), 49 a cuarentena (1,27 %)",
        "B8": "Airflow (WSL) apagado a las 05:00: al encenderlo la corrida programada sale tarde (08:46)",
        "C8": "La corrida termina bien, pero Gold se publica después de las 06:00; catchup=False lanza solo la última",
        "D8": "Sí: métrica Frescura = 227,1 min en Rojo y alerta crítica a las 08:48",
        "E8": "Gold publicado a las 08:47 (≈ 3 h 47 min de retraso respecto al SLA de 05:00-06:00)",
    }))

    print("L3 Runbook:", escribir("L3 Runbook", {
        "B5": "airflow dags trigger hidrodatos_diario · reprocesar: airflow dags backfill -s 2026-11-20T05:00:00 "
              "-e 2026-11-20T05:00:00 hidrodatos_diario (con la fecha sola no encuentra la corrida de las 05:00) "
              "o Trigger con {\"fecha\": \"2026-11-20\"}",
        "B6": "Integra F1-F5 en Bronze → Silver → Gold con calidad y auditoría. Productos: "
              "gold.disponibilidad_activos_diaria, gold.lluvia_subcuenca_diaria y el reporte de calidad del lote",
        "B7": "Diario 05:00 (0 5 * * *), catchup=False, 1 ejecución activa; 4 extracciones en paralelo → validar → "
              "Silver → Gold → reporte → monitoreo; 3 reintentos exponenciales; depende de PostgreSQL, la API y los "
              "archivos F2/F4/F5; SLA 06:00",
        "B8": "API caída: esperar reintento o tasks clear de extraer_api · cambio de esquema: corregir archivo y "
              "re-ejecutar · lote retenido: revisar cuarentena, avisar a F3 y backfill · Gold tarde: ver tarea fallida",
        "B9": "Airflow → DAG → ejecución → tarea → Logs; etl_control.auditoria_ejecucion, metricas_ejecucion, alertas, "
              "v_resumen_ejecuciones; etl_control.reporte_calidad y pipeline/salidas/reporte_calidad_<run_id>.csv",
        "B10": "Nivel 1: responsable de turno del pipeline (falla de tarea) · Nivel 2: líder técnico (Gold no "
               "publicado antes de las 06:00) · Productores F2 / F3 (esquema o datos anómalos)",
    }))

    bitacora = [
        ("24/12/2026", 3, "Decisión", "Orquestador: Apache Airflow 2.11 real en WSL2 (Ubuntu 24.04), LocalExecutor, "
         "metadatos en PostgreSQL (airflow_meta)", "Scripts de instalación y arranque en laboratorios/lab3_orquestacion/airflow"),
        ("24/12/2026", 3, "Cambio", "DAG del equipo: 4 extracciones en paralelo, Datasets (linaje), parámetros fecha y "
         "archivo_activos, monitorear_ejecucion, errores no recuperables", "pipeline/dags/hidrodatos_diario.py"),
        ("24/12/2026", 3, "Hallazgo", "Un reintento de Airflow duplicaba filas en Bronze y la marca de agua podía "
         "retroceder en un reproceso", "Bronze borra el mismo _id_ejecucion antes de insertar; watermark con GREATEST"),
        ("24/12/2026", 3, "Ejecución", "Corrida programada de 05:00 ejecutada a las 08:46 (Airflow apagado): "
         "éxito, 53 950 lecturas, 1,39 % a cuarentena, Gold 34 347 filas; Frescura 227 min Rojo", "Se simula como falla 4 (SLA)"),
        ("24/12/2026", 3, "Incidente", "Falla 1: API en error500; extraer_api reintentada por Airflow",
         "Recuperación automática en ≈ 9,6 min; texto del aviso de reintento corregido (espera real ≈ 9,6 min)"),
        ("24/12/2026", 3, "Incidente", "Falla 2: CSV de activos con esquema cambiado (codigo_activo, tipo_activo)",
         "Falla sin reintentos con mensaje claro; re-ejecución con el archivo correcto"),
        ("24/12/2026", 3, "Incidente", "Falla 3: lote con lecturas negativas (69,91 % válidos)",
         "Lote retenido, Gold no publicado; backfill de 2026-10-20 tras normalizar la API"),
        ("24/12/2026", 3, "Hallazgo", "El comando de backfill de la plantilla (-s 2026-11-20) no encuentra la corrida "
         "de las 05:00", "Runbook: usar -s/-e AAAA-MM-DDT05:00:00 o Trigger con {\"fecha\": ...}"),
        ("24/12/2026", 3, "Decisión", "Alertas a tabla y log siempre; Teams/correo opcionales por variables de entorno",
         "Sin secretos en el repositorio (.env.ejemplo documenta las variables)"),
    ]
    valores = {}
    for i, fila_b in enumerate(bitacora):
        fila = 6 + i
        for col, v in zip("ABCDE", fila_b):
            valores[f"{col}{fila}"] = v
        valores[f"F{fila}"] = "Equipo"
    print("Bitácora:", escribir("Bitácora", valores))


if __name__ == "__main__":
    main()
