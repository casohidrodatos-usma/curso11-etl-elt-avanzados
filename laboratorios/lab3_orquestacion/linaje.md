# Linaje operativo · `gold.lluvia_subcuenca_diaria`

Paso 4 del Laboratorio No. 3 (cuaderno pág. 20). El linaje se documenta de tres maneras que se complementan:

1. **Declarado en el DAG:** cada tarea publica sus entradas y salidas como *Datasets* de Airflow (`inlets`/`outlets`,
   [hidrodatos_diario.py](../../pipeline/dags/hidrodatos_diario.py)). Airflow las dibuja en el grafo con
   *Show datasets* ([captura 10](evidencias/capturas/10_linaje_datasets_grafo.png)) y las lista en *Datasets*.
2. **Registrado en los datos:** cada fila de Bronze y Silver lleva `_fuente`, `_fecha_ingesta`, `_id_ejecucion` (= `run_id`
   de Airflow) y, en Bronze, `_hash_registro`. Gold guarda el `_id_ejecucion` que la publicó. La auditoría
   (`etl_control.auditoria_ejecucion`) registra qué tarea leyó y escribió cuántas filas en cada ejecución.
3. **Traza real de una fila** desde Gold hasta la fuente ([linaje_traza.csv](evidencias/linaje_traza.csv),
   [captura 15](evidencias/capturas/15_linaje_traza_gold.png)), generada con
   [evidencias_lab3.py](evidencias_lab3.py).

## Flujo de la fuente al indicador

```mermaid
flowchart LR
  subgraph FUENTE
    F3["F3 · API /lecturas<br/>(paginada, ?desde=&hasta=)"]
    F4["F4 · estaciones.gpkg<br/>EPSG:32617"]
    F5["F5 · subcuencas.shp<br/>EPSG:4326"]
  end
  subgraph BRONZE
    BL["bronze.lecturas_api<br/>crudo + _hash_registro"]
    BE["bronze.estaciones"]
    BS["bronze.subcuencas"]
  end
  subgraph SILVER
    ST["silver.stg_lecturas_validas"]
    Q["quarantine.lecturas_rechazadas"]
    SL["silver.lecturas<br/>UPSERT (estacion_id, ts)"]
    SE["silver.estaciones"]
    SS["silver.subcuencas<br/>reproyectada a 32617"]
  end
  subgraph GOLD
    G["gold.lluvia_subcuenca_diaria<br/>(fecha, id_subcuenca)"]
  end
  F3 -- extraer_api --> BL
  F4 -- extraer_geo --> BE
  F5 -- extraer_geo --> BS
  BL -- validar_calidad --> ST
  BL -- "validar_calidad (reglas críticas)" --> Q
  ST -- cargar_silver --> SL
  BE -- cargar_silver --> SE
  BS -- "cargar_silver (ST_Transform, ST_MakeValid)" --> SS
  SL -- construir_gold --> G
  SE -- "construir_gold (ST_Within)" --> G
  SS -- construir_gold --> G
```

| Capa | Objeto | Transformación | Tarea |
|---|---|---|---|
| Fuente | F3 API `/lecturas`, F4 `estaciones.gpkg`, F5 `subcuencas.shp` | — | — |
| Bronze | `bronze.lecturas_api`, `bronze.estaciones`, `bronze.subcuencas` | Sin transformar + columnas técnicas (`_fuente`, `_fecha_ingesta`, `_id_ejecucion`, `_hash_registro`) | `extraer_api`, `extraer_geo` |
| Silver | `silver.lecturas`, `silver.estaciones`, `silver.subcuencas` | Validación (12 reglas, Pandera); lo crítico va a cuarentena; tipos y fechas ISO; UPSERT por clave natural; reproyección a EPSG:32617 | `validar_calidad`, `cargar_silver` |
| Gold | `gold.lluvia_subcuenca_diaria` | Unión espacial estación ⊂ subcuenca (`ST_Within`); lluvia acumulada = Σ lluvia del día / n.º de estaciones; nivel máximo; reemplazo por rango de fechas (idempotente) | `construir_gold` |

## Traza de una fila (2026-10-20, SC-03 Río Chico)

| Capa | Evidencia | Filas | `_id_ejecucion` |
|---|---|---|---|
| Gold | 70,3 mm (promedio de 4 estaciones), nivel máx. 4,21 m | 1 | `backfill__2026-10-20T05:00:00-05:00` |
| Silver | Unión espacial: EST-003, EST-015, EST-027 y EST-039 están dentro de SC-03 | 4 | — |
| Silver | `silver.lecturas` de esas estaciones ese día: suma 281,2 mm (281,2 / 4 = 70,3 ✔) | 384 | `scheduled__2026-12-23T10:00:00+00:00` |
| Cuarentena | Regla R01 (lluvia negativa) del lote retenido de la falla 3: no llegaron a Silver | 119 | `manual__2026-12-24_corrida7_falla3_negativos` |
| Bronze | `bronze.lecturas_api`, una copia cruda por cada extracción de ese día (carga inicial, falla 3 y backfill) | 384 × 3 | (las tres ejecuciones) |
| Fuente | F3 · API de telemetría | — | — |

La traza muestra el valor del linaje para operar. El backfill republicó Gold con su propio `_id_ejecucion`, pero las
lecturas de Silver siguen siendo las validadas en la carga inicial: el UPSERT no duplicó nada. Las 119 lluvias negativas del
lote retenido se quedaron en cuarentena y no llegaron al indicador.
