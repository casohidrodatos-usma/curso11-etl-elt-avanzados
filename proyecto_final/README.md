# Proyecto Final · Flujo de integración del Proyecto Aplicado Integrador (30 %)

Implementación funcional y documentada, con demostración y sustentación técnica (Sesión 3, 10 min por equipo) ·
cuaderno págs. 23-24 · diapositivas 11-12 de la Sesión 3.

> **Video de sustentación (8 min):** [Release "Video de sustentación · Proyecto Final"](https://github.com/casohidrodatos-usma/curso11-etl-elt-avanzados/releases/tag/sustentacion-proyecto-final)

El equipo usa el caso integrador **HidroDatos**, con los datos de prueba del curso. El flujo es el que se construyó en los
Laboratorios 1-3 ([pipeline/](../pipeline)) y es la base de los cursos de nube, IA y SIG.

## Ficha del proyecto

| Elemento | Definición del equipo |
|---|---|
| Nombre del proyecto | HidroDatos · flujo diario integrado de lluvia por subcuenca y disponibilidad de activos |
| Problema o caso de uso | Las órdenes de mantenimiento, el catálogo de activos, la telemetría hidrometeorológica y las capas geoespaciales están en sistemas y formatos distintos, con duplicados, valores fuera de rango, fechas mal formadas y geometrías inválidas. No hay una vista diaria confiable de la lluvia por subcuenca ni de la disponibilidad de los activos. |
| Objetivo del flujo de integración | Integrar cada día F1-F5 en Bronze → Silver → Gold (PostgreSQL/PostGIS), de forma incremental e idempotente, validando la calidad dentro del flujo (contrato, cuarentena y reporte). Se orquesta con Apache Airflow, con auditoría, linaje, métricas y alertas, y publica Gold antes de las 06:00. |
| Fuentes (mínimo 3, una geoespacial) | F1 órdenes de trabajo (PostgreSQL, incremental por `updated_at`) · F2 catálogo de activos (CSV, carga completa) · F3 lecturas de telemetría (API REST paginada, incremental) · **F4 estaciones (GeoPackage, EPSG:32617)** · **F5 subcuencas (Shapefile, EPSG:4326)** |
| Productos Gold y consumidores | `gold.lluvia_subcuenca_diaria` (hidrología: lluvia acumulada y nivel máximo por subcuenca) · `gold.disponibilidad_activos_diaria` (mantenimiento) · reporte de calidad del lote (equipo de datos y productores de F3) |

## Diagrama del flujo ETL/ELT

```mermaid
flowchart LR
  subgraph FUENTES
    F1[(F1 órdenes<br/>PostgreSQL)]
    F2[/F2 activos CSV/]
    F3{{F3 API lecturas}}
    F4[/F4 estaciones GPKG/]
    F5[/F5 subcuencas SHP/]
  end
  subgraph BRONZE["BRONZE (crudo + _fuente, _id_ejecucion, _hash_registro)"]
    B1[bronze.ordenes_trabajo]
    B2[bronze.activos_catalogo]
    B3[bronze.lecturas_api]
    B4[bronze.estaciones / subcuencas]
  end
  subgraph CALIDAD["validar_calidad (Pandera, 12 reglas)"]
    V{¿cumple el contrato?}
    Q[(quarantine.*)]
  end
  subgraph SILVER["SILVER (tipos, estándares, UPSERT, EPSG:32617)"]
    S1[silver.ordenes_trabajo]
    S2[silver.activos]
    S3[silver.lecturas]
    S4[silver.estaciones / subcuencas]
  end
  subgraph GOLD
    G1[gold.disponibilidad_activos_diaria]
    G2[gold.lluvia_subcuenca_diaria]
    R[reporte de calidad]
  end
  F1 -->|watermark updated_at| B1
  F2 -->|completa| B2
  F3 -->|watermark ts| B3
  F4 & F5 -->|GeoPandas| B4
  B3 --> V
  V -- sí --> S3
  V -- no --> Q
  B1 --> S1
  B2 --> S2
  B4 -->|ST_MakeValid, ST_Transform| S4
  S1 & S2 --> G1
  S3 & S4 -->|ST_Within| G2
  V --> R
```

Orquestación: DAG `hidrodatos_diario` (Airflow 2.11, diario 05:00). Las 4 extracciones corren en paralelo y luego van
`validar_calidad` → `cargar_silver` → `construir_gold` → `reporte_calidad` → `monitorear_ejecucion`
([diseño, Actividad 3.1](../actividades/sesion_3/README.md)).

## Lista de verificación de entregables

| Entregable | Evidencia |
|---|---|
| ☑ Fuentes de datos identificadas y documentadas | [Actividad 1.3 · perfil de fuentes](../actividades/sesion_1) · hoja "1.3 Perfil fuentes" |
| ☑ Diagrama de flujo ETL/ELT completo | Este documento · [Lab. 1](../laboratorios/lab1_pipeline/README.md) |
| ☑ Transformaciones implementadas y documentadas | [etl_hidrodatos.py](../pipeline/etl_hidrodatos.py) · hoja "L1 Mapeo" |
| ☑ Carga en Bronze, Silver y Gold funcional | [Lab. 1 · capturas Bronze/Silver/Gold y mapa](../laboratorios/lab1_pipeline/README.md) |
| ☑ Carga incremental e idempotencia probadas | [prueba_idempotencia.csv](../laboratorios/lab1_pipeline/evidencias/prueba_idempotencia.csv) (61 918 / 0 / 35) y re-ejecución en Airflow (corrida 2 del Lab. 3) |
| ☑ Reglas de calidad y contrato de datos | [contrato_datos_lecturas.yaml](../actividades/sesion_2/actividad_2_2/contrato_datos_lecturas.yaml) · [matriz de 12 reglas](../laboratorios/lab2_calidad/README.md) |
| ☑ Manejo de errores y zona de cuarentena | [simulación de errores del Lab. 1](../laboratorios/lab1_pipeline/evidencias/simulacion_errores.csv) · `quarantine.*` del Lab. 2 |
| ☑ Orquestación mediante DAG | [hidrodatos_diario.py](../pipeline/dags/hidrodatos_diario.py) · [capturas de Airflow](../laboratorios/lab3_orquestacion/evidencias/capturas) |
| ☑ Trazabilidad y linaje operativo | [linaje.md](../laboratorios/lab3_orquestacion/linaje.md) · auditoría `etl_control.auditoria_ejecucion` |
| ☑ Monitoreo, métricas y alertas | `etl_control.metricas_ejecucion` y `etl_control.alertas` · [Lab. 3](../laboratorios/lab3_orquestacion/README.md) |
| ☑ Bitácora técnica y runbook | Hoja "Bitácora" ([llenar_bitacora.py](../entrega/llenar_bitacora.py)) · [runbook_hidrodatos.md](../laboratorios/lab3_orquestacion/runbook_hidrodatos.md) |
| ☑ Reporte de calidad de datos | `etl_control.reporte_calidad` · hoja "L2 Reporte calidad" (Publicar con advertencia, 98,61 % válidos) |

## Guía de sustentación (10 min)

| Bloque | Tiempo | Qué mostrar |
|---|---|---|
| 1. Problema, fuentes y productos esperados | 1 min | Caso HidroDatos, las 5 fuentes (F4/F5 geoespaciales) y los 2 productos Gold con sus consumidores (ficha) |
| 2. Diagrama de flujo y organización por capas | 2 min | Diagrama de arriba: Bronze crudo con columnas técnicas, Silver estandarizado (UPSERT, 32617), Gold con unión espacial |
| 3. Demostración del DAG en ejecución | 3 min | Airflow: *Trigger* de `hidrodatos_diario`, vista Grid y Graph en vivo, log de una tarea, re-ejecución sin duplicar y backfill de una fecha |
| 4. Calidad: reglas, cuarentena y reporte | 2 min | Matriz de 12 reglas, `quarantine.resumen_rechazos` (748), reporte con semáforo y decisión; falla 3: lote retenido |
| 5. Monitoreo, linaje y lecciones aprendidas | 1 min | Métricas con semáforo, alertas, grafo de Datasets y traza de una fila Gold hasta la API; 2-3 lecciones |
| 6. Preguntas del jurado | 1 min | Respuestas preparadas (abajo) |

### Preparación de la demostración en vivo

Antes de la sesión, en Ubuntu (WSL), desde la raíz del repositorio:

```bash
bash laboratorios/lab3_orquestacion/airflow/iniciar_airflow.sh normal   # Airflow en http://localhost:8080 + API
source laboratorios/lab3_orquestacion/airflow/entorno.sh
airflow dags list-import-errors                                         # debe responder "No data found"
```

Durante la demo: *Trigger DAG* desde la interfaz (o `airflow dags trigger hidrodatos_diario`). Si hay algún problema con
la red o el equipo, se muestran las capturas 01-15 de
[laboratorios/lab3_orquestacion/evidencias/capturas](../laboratorios/lab3_orquestacion/evidencias/capturas).

### Preguntas que el equipo debe poder responder

| Pregunta | Respuesta del equipo |
|---|---|
| ¿Qué ocurre si el pipeline se ejecuta dos veces el mismo día? | Nada se duplica. La marca de agua hace que la segunda ejecución lea 0 filas nuevas, Silver usa UPSERT por clave natural, Gold se reemplaza por rango de fechas y Bronze borra su propio `_id_ejecucion` antes de insertar. Probado: corrida 2 del Lab. 3 y prueba de idempotencia del Lab. 1. |
| ¿Cómo se reprocesa una fecha específica sin afectar las demás? | `airflow dags backfill -s 2026-11-20T05:00:00 -e 2026-11-20T05:00:00 hidrodatos_diario`, o *Trigger* con `{"fecha": "2026-11-20"}`. Solo se extrae ese día, Gold se reemplaza solo para esa fecha y la marca de agua no retrocede. Probado con el día 2026-10-20 (falla 3). |
| ¿Cómo sabe el consumidor que los datos de hoy son confiables? | Por el reporte de calidad del lote (semáforo por dimensión y decisión), las métricas de frescura y rechazo, y porque Gold solo se publica si el lote cumple el contrato (≥ 98 % válidos). Si no lo cumple, el lote se retiene y se alerta. |
| ¿Qué pasa con un registro rechazado y quién lo corrige? | Va a `quarantine.lecturas_rechazadas` con el registro original, la regla y el motivo. El productor de F3 corrige en el origen y `reprocesar_cuarentena()` lo vuelve a validar y lo carga a Silver (40/40 en el Lab. 2). El equipo de datos lo avisa y le da seguimiento. |
| ¿Qué parte del flujo cambiaría al migrarlo a la nube? | La infraestructura, no la lógica. Airflow pasaría a un servicio administrado, PostgreSQL/PostGIS a una base administrada, los archivos y Bronze a almacenamiento de objetos, las credenciales a un gestor de secretos y las alertas a Teams o correo. El código de extracción, las reglas, el linaje y la idempotencia se mantienen. |
