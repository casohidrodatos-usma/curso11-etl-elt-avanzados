# Sesión 3 · Orquestación, trazabilidad y monitoreo de flujos de datos

## Actividad 3.1 · Diseño del DAG `hidrodatos_diario` (equipos · 30 min)

Cuaderno, pág. 17; diapositivas 5 y 6 de la Sesión 3. Diseño completo del equipo:
[actividad_3_1/diseno_dag.yaml](actividad_3_1/diseno_dag.yaml). También en la hoja "3.1 Diseño DAG" del libro
del equipo (`entrega/llenar_3_1_diseno_dag.py` la llena desde el YAML).

| # | Tarea (`task_id`) | Depende de | Operador | Reintentos / espera | Tiempo máx. |
|---|---|---|---|---|---|
| 1 | `extraer_ordenes` | — | PythonOperator | 3 / 5 min | 10 min |
| 2 | `extraer_activos` | — (en paralelo) | PythonOperator | 3 / 5 min (exponencial) | 5 min |
| 3 | `extraer_api` | — (en paralelo) | PythonOperator | 3 / 5 min (exponencial) | 15 min |
| 4 | `extraer_geo` | — (en paralelo) | PythonOperator | 3 / 5 min (exponencial) | 5 min |
| 5 | `validar_calidad` | tareas 1, 2, 3 y 4 | PythonOperator | 3 / 5 min (exponencial) | 10 min |
| 6 | `cargar_silver` | `validar_calidad` | PythonOperator | 3 / 5 min (exponencial) | 10 min |
| 7 | `construir_gold` | `cargar_silver` | PythonOperator | 3 / 5 min (exponencial) | 10 min |
| 8 | `reporte_calidad` | `construir_gold` | PythonOperator | 3 / 5 min (exponencial) | 5 min |

**Programación:** `0 5 * * *` (diario a las 05:00) · **catchup:** `False` · **Propietario:** `equipo_datos`

```mermaid
flowchart LR
    O[extraer_ordenes] --> V[validar_calidad]
    A[extraer_activos] --> V
    P[extraer_api] --> V
    G[extraer_geo] --> V
    V --> S["cargar_silver<br/>(+ cuarentena)"] --> D[construir_gold] --> R["reporte_calidad<br/>(semáforo)"]
```

- Las 4 extracciones corren en paralelo, cada una con su marca de agua; `validar_calidad` espera a las 4.
- Cada tarea tiene 3 reintentos con espera de 5 min que crece en forma exponencial. Si una tarea falla
  definitivamente, `on_failure_callback = alerta_falla` avisa al responsable y las siguientes no se ejecutan
  (`upstream_failed`).
- **Tiempo máximo (propuesta del equipo):** se configurará como `execution_timeout` en el Lab. 3. La ruta crítica
  (`extraer_api` 15 + validar 10 + silver 10 + gold 10 + reporte 5 = 50 min) termina a las 05:50, antes del
  SLA de frescura de las 06:00 (diapositiva 8). Con la carga de octubre de 2026 cada tarea duró entre 0,1 s y
  16,7 s, así que los máximos dejan margen para lotes más grandes o una API lenta.

**Verificación:** [actividad_3_1/verificar_diseno.py](actividad_3_1/verificar_diseno.py) compara el diseño con el
DAG de referencia (`recursos/04_codigo_base/dags/hidrodatos_diario.py`), guarda las duraciones medidas en
`etl_control.auditoria_ejecucion` (`duraciones_medidas.csv`) y comprueba la ruta crítica frente al SLA:

```bash
python actividades/sesion_3/actividad_3_1/verificar_diseno.py   # RESULTADO: diseño consistente
```
