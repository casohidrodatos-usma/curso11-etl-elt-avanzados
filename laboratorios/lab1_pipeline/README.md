# Laboratorio No. 1 · Pipeline ETL/ELT multifuente (20 %)

Equipos de 3-4 · 140 min · Python, SQL y PostgreSQL/PostGIS · caso integrador HidroDatos (cuaderno págs. 5 y 9-11).

**Código:** [`pipeline/etl_hidrodatos.py`](../../pipeline/etl_hidrodatos.py), copia de trabajo del código base del curso
(`recursos/04_codigo_base/`) con los `TODO` del Lab. 1 resueltos.

## Diagrama de flujo

```mermaid
flowchart LR
  subgraph F[Fuentes]
    F1[F1 mant.ordenes_trabajo<br/>PostgreSQL · incremental updated_at]
    F2[F2 activos_catalogo.csv<br/>carga completa]
    F3[F3 API /lecturas<br/>incremental ts ?desde=&hasta=]
    F4[F4 estaciones.gpkg<br/>EPSG:32617 · completa]
    F5[F5 subcuencas.shp<br/>EPSG:4326 · completa]
  end
  subgraph B[Bronze · dato crudo + _fuente, _fecha_ingesta, _id_ejecucion, _hash_registro]
    B1[bronze.ordenes_trabajo · append]
    B2[bronze.activos_catalogo · reemplazo]
    B3[bronze.lecturas_api · append]
    B4[bronze.estaciones · reemplazo]
    B5[bronze.subcuencas · reemplazo]
  end
  subgraph S[Silver · limpio, tipado, sin duplicados, EPSG:32617]
    S1[silver.ordenes_trabajo<br/>estados 10 → 3 · UPSERT]
    S2[silver.activos<br/>tipos 22 → 8 · sin duplicados]
    S3[silver.lecturas<br/>ISO 8601 · punto decimal · UPSERT]
    S4[silver.estaciones · Point 32617]
    S5[silver.subcuencas<br/>4326 → 32617 · ST_MakeValid]
  end
  subgraph G[Gold · reemplazo por rango de fechas]
    G1[gold.disponibilidad_activos_diaria<br/>activo → estación → subcuenca]
    G2[gold.lluvia_subcuenca_diaria<br/>unión espacial ST_Within]
  end
  F1-->B1-->S1-->G1
  F2-->B2-->S2-->G1
  F3-->B3-->S3-->G2
  F4-->B4-->S4
  F5-->B5-->S5
  S4-->G1
  S5-->G1
  S4-->G2
  S5-->G2
```

## Cómo ejecutarlo

1. **Base de datos** (LEEME del curso): PostgreSQL 14+ con PostGIS; desde `recursos/02_base_de_datos/`:
   `createdb hidrodatos`, `psql -d hidrodatos -f 01_crear_base_hidrodatos.sql`, `psql -d hidrodatos -f 02_cargar_ordenes_trabajo.sql`.
2. **API simulada** en otra terminal: `python recursos/01_datasets/F3_lecturas_api/api_lecturas_mock.py`.
3. **Configuración:** copiar `pipeline/.env.ejemplo` como `pipeline/.env` y poner usuario y contraseña en `PG_URL`.
4. **Pipeline:** `cd pipeline` y `python etl_hidrodatos.py`.

Pruebas y evidencias (desde la raíz del repositorio):

| Script | Qué hace | Evidencia |
|---|---|---|
| `python laboratorios/lab1_pipeline/prueba_idempotencia.py` | Parte de cero (scripts 02 y 04) y ejecuta las 3 corridas de la prueba | [prueba_idempotencia.csv](evidencias/prueba_idempotencia.csv) |
| `python laboratorios/lab1_pipeline/simulacion_errores.py` | Provoca las 4 fallas de la plantilla | [simulacion_errores.csv](evidencias/simulacion_errores.csv) |
| `python laboratorios/lab1_pipeline/capturas.py` | Genera las capturas de Bronze, Silver y Gold | [capturas/](evidencias/capturas/) |

## Cómo se cumple cada paso del cuaderno (pág. 9)

| Paso | Implementación |
|---|---|
| 1 · Prepare la base | Scripts 01 y 02 del curso: esquemas `bronze`, `silver`, `gold`, `etl_control` y `etl_control.watermark`; 61 918 órdenes en `mant` |
| 2 · Extraiga | F2 completa; F1 incremental por `updated_at`; F3 incremental con `?desde=` (+ `&hasta=`); F4 y F5 con GeoPandas |
| 3 · Bronze | Sin transformar, con `_fuente`, `_fecha_ingesta`, `_id_ejecucion` y `_hash_registro` (SHA-256 del registro; WKB para geometrías) |
| 4 · Silver | Tipos, nombres y estados estandarizados, fechas ISO 8601, deduplicación por clave y reproyección a EPSG:32617 |
| 5 · Gold | `gold.disponibilidad_activos_diaria` (con `id_subcuenca` vía estación) y `gold.lluvia_subcuenca_diaria` (unión espacial) |
| 6 · Idempotencia | UPSERT `ON CONFLICT` por clave natural (solo actualiza si cambian los valores); Gold por reemplazo del rango de fechas |
| 7 · Errores | `try/except` por fuente en `ejecutar_pipeline()`, reintentos con espera exponencial en la API, auditoría en `etl_control.auditoria_ejecucion` y en `pipeline/logs/pipeline.log` |
| 8 · Marca de agua | Se actualiza en la misma transacción que Silver: solo avanza si la carga termina con éxito |

## Decisiones de diseño

- **Marca de agua de F3 (TODO del código base):** se pide a la API la ventana `(marca de agua, ahora]`. Las 12 lecturas
  con fecha futura (2027) no entran y no adelantan la marca de agua; si lo hicieran, las lecturas reales siguientes se perderían.
- **Estados de F1:** 10 formas de escribir → `ABIERTA`, `EN PROCESO`, `CERRADA`; `fecha_cierre` nula si el estado no es `CERRADA`.
- **Tipos de F2:** 22 variantes (mayúsculas, sin tildes, espacios al final, sinónimos) → 8 tipos. "Bomba centrífuga" y
  "generador eléctrico" se asignan a Bomba y Generador.
- **Duplicados de F2:** las 15 copias con valores distintos solo difieren en espacios y mayúsculas del nombre; se conserva una.
- **SC-07:** se repara con `ST_MakeValid` para que la unión espacial no falle; el registro de geometrías inválidas y la
  cuarentena se formalizan en el Lab. 2.
- **Reglas de calidad** (rangos, integridad referencial, EST-099): se agregan en el Lab. 2, entre Bronze y Silver.

## Resultados

**Prueba de idempotencia** (`silver.ordenes_trabajo`):

| Ejecución | Leídos | Insertados | Actualizados | Total | ¿Duplicados? |
|---|---|---|---|---|---|
| 1 · Carga inicial | 61 918 | 61 918 | 0 | 61 918 | No |
| 2 · Repetida (misma marca de agua) | 61 918 | 0 | 0 | 61 918 | No |
| 3 · Con cambios simulados (script 03) | 35 | 10 | 25 | 61 928 | No |

Una repetición normal, con la marca de agua ya actualizada, lee 0 filas. En la ejecución 2 los conteos de Silver y Gold
son idénticos a los de la ejecución 1.

**Simulación de errores:** ver [simulacion_errores.csv](evidencias/simulacion_errores.csv). La simulación de una fecha
inválida reveló un error real (un lote sin registros válidos hacía fallar la carga), que se corrigió.

**Capturas:** [Bronze](evidencias/capturas/1_bronze.png) · [Silver](evidencias/capturas/2_silver.png) ·
[Gold](evidencias/capturas/3_gold.png) · [mapa de Gold](evidencias/capturas/4_mapa_gold_lluvia.png)

![Mapa de lluvia acumulada por subcuenca](evidencias/capturas/4_mapa_gold_lluvia.png)
