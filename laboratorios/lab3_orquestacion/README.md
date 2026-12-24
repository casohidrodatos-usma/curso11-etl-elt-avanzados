# Laboratorio No. 3 · Orquestación, trazabilidad y monitoreo (20 %)

Equipos de 3-4 · 140 min · Apache Airflow (o equivalente) y Git · cuaderno págs. 18-21.

Punto de partida: `recursos/04_codigo_base/dags/hidrodatos_diario.py`, `recursos/03_plantillas/runbook_hidrodatos.md` y el
diseño de la [Actividad 3.1](../../actividades/sesion_3/README.md).

## Qué se implementó

| Paso (cuaderno pág. 18) | Implementación |
|---|---|
| 1 · Funciones de los Labs. 1 y 2 como tareas | [`pipeline/dags/hidrodatos_diario.py`](../../pipeline/dags/hidrodatos_diario.py): 9 `PythonOperator` que llaman a [`etl_hidrodatos.py`](../../pipeline/etl_hidrodatos.py) |
| 2 · Programación, dependencias, reintentos y alertas | `0 5 * * *` (America/Panama), `catchup=False`, 4 extracciones en paralelo → validar → Silver → Gold → reporte → monitoreo; 3 reintentos con espera exponencial (5 min, tope 20); `on_retry_callback` y `on_failure_callback` → `emitir_alerta()` |
| 3 · Auditoría | Cada tarea escribe en `etl_control.auditoria_ejecucion` con `run_id` de Airflow; vista `etl_control.v_resumen_ejecuciones` ([lab3_observabilidad.sql](../../pipeline/sql/lab3_observabilidad.sql)) |
| 4 · Linaje | Datasets de Airflow (`inlets`/`outlets`) + columnas técnicas + traza real de una fila: [linaje.md](linaje.md) |
| 5 · Métricas de observabilidad | Tarea `monitorear_ejecucion`: volumen, frescura, duración, tasa de rechazo y errores, con umbral, semáforo y alerta → `etl_control.metricas_ejecucion` |
| 6 · Simulación de 4 fallas | Ver tabla abajo (capturas 03-09) |
| 7 · Runbook y bitácora | [runbook_hidrodatos.md](runbook_hidrodatos.md); hojas "L3 Runbook" y "Bitácora" del libro del equipo |

### Ajustes del equipo respecto al DAG de referencia
1. Las 4 extracciones de la Actividad 3.1 en paralelo, incluida `extraer_activos` (F2), con `execution_timeout` por tarea.
2. Errores no recuperables (cambio de esquema, lote retenido) fallan sin gastar reintentos. Los reintentos son idempotentes:
   Bronze borra el mismo `_id_ejecucion` antes de insertar y la marca de agua nunca retrocede (`GREATEST`).
3. `reporte_calidad` y la nueva `monitorear_ejecucion` corren aunque algo falle antes (`all_done`): un lote retenido también
   tiene su reporte y sus métricas.
4. Parámetros `fecha` (reprocesar un día sin mover la marca de agua; un backfill la toma de la fecha lógica) y
   `archivo_activos`. `max_active_runs=1`. `start_date` 2026-10-01 para poder reprocesar octubre.
5. Gold se reconstruye solo para las fechas que la ejecución trajo: una re-ejecución sin datos nuevos no toca Gold.

## Cómo ejecutarlo

Airflow corre en WSL2 + Ubuntu 24.04 (Airflow no se ejecuta de forma nativa en Windows). PostgreSQL es el mismo de Windows
(`networkingMode=mirrored`). Desde la raíz del repositorio, en Ubuntu:

```bash
bash laboratorios/lab3_orquestacion/airflow/instalar_airflow.sh      # una vez: venv, Airflow 2.11.2, base airflow_meta, usuario admin
bash laboratorios/lab3_orquestacion/airflow/iniciar_airflow.sh normal  # webserver :8080, scheduler y API simulada (modo normal)
source laboratorios/lab3_orquestacion/airflow/entorno.sh
airflow dags unpause hidrodatos_diario
airflow dags trigger hidrodatos_diario
```

La contraseña del usuario `admin` se genera al instalar y queda en `~/airflow/admin_password.txt` (fuera del repositorio).
Evidencias, desde Windows con el venv del curso:

```bash
python laboratorios/lab3_orquestacion/evidencias_lab3.py      # CSV + capturas 12-15 desde la base
python laboratorios/lab3_orquestacion/capturas_airflow.py     # capturas 01-11 de la interfaz de Airflow (Playwright)
python entrega/llenar_lab3.py                                 # hojas L3 y Bitácora del libro del equipo
```

## Registro de ejecuciones (24/12/2026, después de `04_reiniciar_entorno.sql`)

| # | run_id | Qué se probó | Leídas | Escritas Silver | Rechazadas | Estado |
|---|---|---|---|---|---|---|
| 1 | `scheduled__2026-12-23T10:00:00+00:00` | Corrida programada de 05:00, ejecutada a las 08:46 (falla 4) | 117 480 | 116 672 | 748 | success |
| 2 | `manual__…_corrida2_reejecucion` | Re-ejecución inmediata: idempotencia | 1 612 | 1 552 | 0 | success |
| 3 | `manual__…_corrida3_incremental_f1` | 35 cambios en F1 (script 03 del curso) | 1 647 | 1 587 | 0 | success |
| 4 | `manual__…_corrida4_falla1_api` | Falla 1: API `error500` | 1 612 | 1 552 | 0 | success tras reintento |
| 5 | `manual__…_corrida5_falla2_esquema_csv` | Falla 2: CSV con esquema cambiado | 52 | — | — | failed |
| 6 | `manual__…_corrida6_recuperacion_esquema` | Recuperación de la falla 2 | 1 612 | 1 552 | 0 | success |
| 7 | `manual__…_corrida7_falla3_negativos` | Falla 3: API `negativos`, día 2026-10-20 | 5 474 | — | 1 162 | failed (lote retenido) |
| 8 | `backfill__2026-10-20T05:00:00-05:00` | Reproceso del día con datos corregidos | 5 474 | 1 552 | 49 | success |

Leídas/escritas suman todas las fuentes de la ejecución (en las corridas 2-6, el catálogo F2 completo y las capas geo).
La tasa de rechazo de la métrica se calcula solo sobre las lecturas F3: 1,39 % en la corrida 1, 30,09 % en la 7 y 1,27 % en la 8.
Detalle: [registro_ejecuciones.csv](evidencias/registro_ejecuciones.csv), [auditoria_lab3.csv](evidencias/auditoria_lab3.csv),
[metricas_ejecucion.csv](evidencias/metricas_ejecucion.csv), [alertas.csv](evidencias/alertas.csv).

## Simulación de fallas

| Falla | Cómo se provoca | Comportamiento | ¿Se detectó? | Recuperación |
|---|---|---|---|---|
| 1 · API no disponible | `iniciar_airflow.sh error500` | `extraer_api` agota sus 3 intentos internos; Airflow la reintenta; la marca de agua no avanza | Alerta de reintento (advertencia) 08:51:17 | ≈ 9,6 min, automática |
| 2 · Cambio de esquema en el CSV | conf `archivo_activos=activos_catalogo_v2_esquema_cambiado.csv` | `ErrorNoRecuperable` sin reintentos; faltan `id_activo` y `tipo`; lo posterior queda `upstream_failed` | Alerta crítica 09:01:34 + Errores/Frescura en Rojo | < 1 min, re-ejecución con el archivo correcto |
| 3 · Lote con lecturas negativas | `iniciar_airflow.sh negativos` + conf `fecha=2026-10-20` | `LoteRetenido`: 69,91 % válidos (< 98 %), 1 162 a cuarentena, Gold no se publica | Alerta crítica 09:02:40 + Tasa de rechazo 30,09 % Rojo | ≈ 1 min tras normalizar la API: backfill del día |
| 4 · Supera el SLA de frescura | Airflow apagado a las 05:00; la corrida programada sale al encenderlo (08:46) | La corrida termina bien, pero tarde | Frescura 227,1 min Rojo, alerta crítica 08:48 | Gold a las 08:47 (≈ 3 h 47 min de retraso) |

Capturas: [01 grid](evidencias/capturas/01_grid_ejecuciones.png) · [02 corrida exitosa](evidencias/capturas/02_grafo_corrida1_exitosa.png) ·
[03](evidencias/capturas/03_falla1_api_intento1_fallido.png)/[04](evidencias/capturas/04_falla1_api_intento2_exitoso.png) falla 1 ·
[05](evidencias/capturas/05_falla2_esquema_csv_grafo.png)/[06](evidencias/capturas/06_falla2_esquema_csv_log.png) falla 2 ·
[07](evidencias/capturas/07_falla3_lote_retenido_grafo.png)/[08](evidencias/capturas/08_falla3_lote_retenido_log.png) falla 3 ·
[09 backfill](evidencias/capturas/09_reproceso_backfill_grafo.png) · [10 linaje](evidencias/capturas/10_linaje_datasets_grafo.png) ·
[11 lista](evidencias/capturas/11_lista_ejecuciones.png) · [12 registro y auditoría](evidencias/capturas/12_registro_ejecuciones_auditoria.png) ·
[13 métricas](evidencias/capturas/13_metricas_ejecucion.png) · [14 alertas](evidencias/capturas/14_alertas.png) ·
[15 traza de linaje](evidencias/capturas/15_linaje_traza_gold.png)

## Hallazgos
- El comando de reproceso de la plantilla (`backfill -s 2026-11-20 -e 2026-11-20`) responde "No run dates were found": la
  corrida es a las 05:00, no a las 00:00. El runbook usa `-s/-e 2026-11-20T05:00:00`.
- Con `retry_delay` de 5 min y espera exponencial, el primer reintento tardó ≈ 9,6 min. El aviso de reintento lo indica
  así y no promete 5 min.
- En la corrida 2, "Errores de tarea" está en Amarillo porque `reporte_calidad` y `monitorear_ejecucion` se re-ejecutaron a
  mano (tras un ajuste del mensaje "Sin lecturas nuevas"). Airflow cuenta esa re-ejecución como un segundo intento.
- Las alertas solo salen a tabla y log mientras no se configure un webhook de Teams o SMTP en `pipeline/.env`
  (variables en [.env.ejemplo](../../pipeline/.env.ejemplo)).
