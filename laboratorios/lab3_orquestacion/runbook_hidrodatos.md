# Runbook · Pipeline hidrodatos_diario

> Versión del equipo de la plantilla del curso (`recursos/03_plantillas/runbook_hidrodatos.md`), probada en el
> Laboratorio No. 3. Para que la opere alguien que no construyó el pipeline. Los comandos se ejecutan en Ubuntu (WSL),
> desde la raíz del repositorio, después de `source laboratorios/lab3_orquestacion/airflow/entorno.sh`.

## 1. Propósito
- **Qué hace:** integra órdenes de trabajo (F1), catálogo de activos (F2), lecturas de la API (F3) y capas geoespaciales
  (F4, F5) en las capas Bronze → Silver → Gold de PostgreSQL/PostGIS. Valida la calidad, aparta lo que no cumple
  (cuarentena) y publica Gold solo si el lote es aceptable.
- **Productos:** `gold.disponibilidad_activos_diaria`, `gold.lluvia_subcuenca_diaria` y el reporte de calidad del lote
  (`etl_control.reporte_calidad`).
- **Usuarios:** analistas de hidrología (lluvia acumulada y nivel por subcuenca) y de mantenimiento (disponibilidad de
  activos). Consumen Gold a partir de las 06:00.

## 2. Programación y dependencias
| Elemento | Valor |
|---|---|
| DAG | `hidrodatos_diario` ([pipeline/dags/hidrodatos_diario.py](../../pipeline/dags/hidrodatos_diario.py)) |
| Programación | diaria 05:00 hora de Panamá (`0 5 * * *`), `catchup = False`, una ejecución activa a la vez |
| Orden | `extraer_ordenes`, `extraer_activos`, `extraer_api`, `extraer_geo` (en paralelo) → `validar_calidad` → `cargar_silver` → `construir_gold` → `reporte_calidad` → `monitorear_ejecucion` |
| Reintentos | 3, base 5 min, espera exponencial con tope de 20 min. La API además reintenta 3 veces dentro de la tarea. Los errores no recuperables (cambio de esquema, lote retenido) fallan sin reintentar. |
| Tiempo máximo por tarea | 5–15 min (`execution_timeout`); ruta crítica 50 min |
| Dependencias externas | PostgreSQL `hidrodatos` (localhost:5432), API de lecturas (localhost:8000), carpeta de archivos F2/F4/F5 (`DATOS_DIR`) |
| SLA de frescura | Gold del día publicado **antes de las 06:00** (≤ 60 min desde la hora programada). Métrica Frescura, semáforo Rojo si se incumple. |

## 3. Operación manual
```bash
# Arrancar / detener Airflow (webserver http://localhost:8080, scheduler y API simulada)
bash laboratorios/lab3_orquestacion/airflow/iniciar_airflow.sh normal
bash laboratorios/lab3_orquestacion/airflow/detener_airflow.sh

# Ejecutar ahora
airflow dags trigger hidrodatos_diario

# Reprocesar una fecha (es seguro: el pipeline es idempotente). La fecha lógica incluye la hora programada (05:00).
# Con la fecha sola (-s 2026-11-20) Airflow responde "No run dates were found": se busca 00:00 y la corrida es a las 05:00.
airflow dags backfill -s 2026-11-20T05:00:00 -e 2026-11-20T05:00:00 hidrodatos_diario
#   alternativa desde la interfaz: Trigger DAG w/ config -> {"fecha": "2026-11-20"}

# Limpiar y reintentar solo una tarea fallida (y las que dependen de ella)
airflow tasks clear hidrodatos_diario -t '^extraer_api$' -s 2026-11-20T05:00:00 -e 2026-11-20T05:00:00 --downstream -y

# Usar otro archivo de activos (p. ej., mientras se corrige un cambio de esquema)
airflow dags trigger hidrodatos_diario --conf '{"archivo_activos": "activos_catalogo.csv"}'
```

## 4. Fallas frecuentes
| Síntoma | Causa probable | Qué hacer |
|---|---|---|
| `extraer_api` falla tras 3 reintentos | API caída o lenta (HTTP 500, tiempo de espera) | Comprobar `curl http://localhost:8000/lecturas?desde=2026-11-20T00:00:00`. Si la API vuelve, Airflow reintenta solo. Si se agotaron los reintentos: `tasks clear` de `extraer_api` con `--downstream`. La marca de agua no avanzó, así que no se pierden lecturas. |
| `extraer_activos` falla con `ErrorNoRecuperable: Cambio de esquema` (antes `KeyError`) | El CSV llegó con columnas renombradas (p. ej., `codigo_activo` en lugar de `id_activo`) | No reintentar: el error lo dice el log. Pedir al productor de F2 el archivo correcto o ajustar el mapeo. Re-ejecutar con el archivo correcto (`--conf archivo_activos`). Las demás fuentes ya quedaron en Bronze. |
| Tasa de rechazo > umbral (2 %) y `validar_calidad` falla con `LoteRetenido` | Lote con datos anómalos (p. ej., lluvias negativas) | Gold **no** se publica (es lo esperado). Revisar `quarantine.resumen_rechazos` y el reporte. Avisar al productor F3. Cuando entregue datos corregidos, reprocesar la fecha con `backfill`. |
| Gold sin datos del día (Frescura Rojo) | Falló una tarea anterior (upstream_failed), la API no entregó lecturas nuevas o el scheduler/WSL estaba apagado a las 05:00 | Ver qué tarea falló en la vista Grid. Si el equipo estuvo apagado, la ejecución sale tarde al encender (`catchup = False` solo lanza la última). Revisar el Volumen: 0 lecturas/día → API sin datos nuevos. Corregir la causa y reprocesar la fecha. |

## 5. Dónde mirar
- **Logs:** interfaz de Airflow → DAG → ejecución → tarea → *Logs* (o `~/airflow/logs/dag_id=hidrodatos_diario/`).
- **Alertas:** `SELECT * FROM etl_control.alertas ORDER BY fecha DESC LIMIT 20;` y `pipeline/logs/alertas.log`.
- **Métricas:** `SELECT * FROM etl_control.metricas_ejecucion WHERE run_id = '<run_id>';` (Volumen, Frescura, Duración, Tasa de rechazo, Errores de tarea).
- **Resumen por ejecución:** `SELECT * FROM etl_control.v_resumen_ejecuciones ORDER BY inicio DESC;`
- **Auditoría:** `SELECT * FROM etl_control.auditoria_ejecucion ORDER BY inicio DESC LIMIT 20;`
- **Marca de agua:** `SELECT * FROM etl_control.watermark;`
- **Cuarentena:** `SELECT * FROM quarantine.resumen_rechazos;`
- **Reporte de calidad:** `SELECT * FROM etl_control.reporte_calidad WHERE run_id = '<run_id>';` y `pipeline/salidas/reporte_calidad_<run_id>.csv`.
- **Linaje:** interfaz de Airflow → Datasets, o el grafo del DAG con *Show datasets* ([linaje.md](linaje.md)).

## 6. Contactos y escalamiento
> Completar con los nombres del equipo (no se publican teléfonos ni correos personales en este repositorio público).

| Nivel | Quién | Cuándo |
|---|---|---|
| 1 | Responsable de turno del pipeline (owner `equipo_datos`) | Falla de una tarea: recibe la alerta, revisa el log y aplica la sección 4 |
| 2 | Líder técnico del equipo de datos | Falla que impide publicar Gold antes del SLA (06:00), o más de una ejecución fallida seguida. Avisa a los usuarios del retraso. |
| Productor F3 | Responsable de la telemetría / API de lecturas | Cambios de esquema o datos anómalos en la API (lote retenido) |
| Productor F2 | Responsable del catálogo de activos | Cambio de esquema en el CSV de activos |
