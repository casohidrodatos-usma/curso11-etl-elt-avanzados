# Laboratorio No. 2 · Validación y calidad de datos en el pipeline (20 %)

Equipos de 3-4 · 160 min · Pandera y GeoPandas/PostGIS · cuaderno págs. 14-16 · diapositivas 5, 9, 10 y 11 de la Sesión 2.

Base: contrato de datos de la Actividad 2.2
([contrato_datos_lecturas.yaml](../../actividades/sesion_2/actividad_2_2/contrato_datos_lecturas.yaml)).

## Qué se implementó

| Paso (diapositiva 11) | Implementación |
|---|---|
| 1 · Matriz ≥ 8 reglas, 2 geoespaciales | 12 reglas (R01–R12), 3 geoespaciales: [matriz_reglas.csv](evidencias/matriz_reglas.csv) |
| 2 · Severidad | Crítica → cuarentena; Advertencia → pasa a Silver y queda en `quarantine.lecturas_advertencias` |
| 3 · Pandera en modo `lazy` | [`pipeline/validaciones_calidad.py`](../../pipeline/validaciones_calidad.py): esquema de críticas y de advertencias; cada falla se atribuye a su regla |
| 4 · Cuarentena | `quarantine.lecturas_rechazadas` (script 01 del curso): registro original, regla, motivo, `_id_ejecucion` y fecha |
| 5 · Geometrías F4 y F5 | `cargar_silver_geo()`: ST_MakeValid, CRS 32617, (0,0), dentro de la cuenca y solapamientos; registro en `quarantine.geometrias_rechazadas` |
| 6 · Indicadores y decisión | `reporte_calidad()` → `etl_control.reporte_calidad`; si la decisión es "Retener el lote", Gold no se publica |

Flujo: `extraer_* → Bronze → validar_calidad() → silver.stg_lecturas_validas → cargar_silver_lecturas() → reporte_calidad() → Gold`.
Tablas nuevas del equipo: [`pipeline/sql/lab2_calidad.sql`](../../pipeline/sql/lab2_calidad.sql).

## Cómo ejecutarlo

Con PostgreSQL y la API simulada en marcha (ver Lab. 1), desde la raíz del repositorio:

```bash
python laboratorios/lab2_calidad/ejecutar_lab2.py    # parte de cero, ejecuta y genera las evidencias
python laboratorios/lab2_calidad/capturas.py         # capturas de cuarentena, reporte y geometrías
```

## Resultados del lote (53 950 lecturas)

**Matriz de reglas**

| # | Campo | Tipo | Criterio | Severidad | Fallas |
|---|---|---|---|---|---|
| R01 | lluvia_mm | Rango | 0 ≤ lluvia ≤ 200 mm | Crítica | 162 |
| R02 | geometry (F5) | Geoespacial | Válida y CRS 32617 | Crítica | 12 (CRS 4326; SC-07 inválida) |
| R03 | estacion_id | Formato | `^EST-\d{3}$` | Crítica | 0 |
| R04 | estacion_id | Integridad referencial | Existe en `silver.estaciones` | Crítica | 96 |
| R05 | estacion_id + ts | Unicidad | Sin duplicados | Crítica | 250 |
| R06 | lluvia_mm | Completitud | No nula | Crítica | 200 |
| R07 | ts | Formato | ISO 8601 | Crítica | 40 |
| R08 | lluvia_mm | Formato | Punto decimal | Crítica | 40 |
| R09 | ts | Rango | No futura, múltiplo de 15 min | Crítica | 0 |
| R10 | temp_c, nivel_m | Rango | 10–45 °C y 0–15 m | Advertencia | 10 |
| R11 | geometry (F4) | Geoespacial | No nula ni (0,0) | Crítica | 1 (EST-040) |
| R12 | geometry (F4) | Geoespacial | Dentro de la cuenca | Advertencia | 1 (EST-038) |

R03 y R09 no fallan en este lote: no hay códigos mal formados, y las lecturas futuras quedan fuera desde la extracción
(ventana `(marca de agua, ahora]`). Se mantienen porque protegen ante lotes futuros.

**Cuarentena:** 748 lecturas (R05 250 · R06 200 · R01 162 · R04 96 · R07 40), 10 advertencias y 6 registros
geoespaciales. Ver [cuarentena_resumen.csv](evidencias/cuarentena_resumen.csv) y
[captura](evidencias/capturas/1_cuarentena.png).

**Validaciones geoespaciales** ([validaciones_geo.csv](evidencias/validaciones_geo.csv)):

| Validación | Afectados | Acción |
|---|---|---|
| Validez de la geometría | 1 (SC-07) | ST_MakeValid; 0 inválidas después |
| CRS esperado (EPSG:32617) | 12 (F5) | Reproyectadas con ST_Transform |
| Dentro del área de la cuenca | 1 (EST-038) | Advertencia: pasa y se registra |
| Solapamientos entre subcuencas | 2 (SC-07 con SC-08 y SC-11) | Hallazgo nuevo: la reparación de SC-07 se superponía 3,63 y 5,62 km²; se recorta SC-07 (ST_Difference); quedan 0 |
| Coordenadas nulas o en (0,0) | 1 (EST-040) | Sin geometría en Silver + cuarentena |

**Reporte de calidad** ([reporte_calidad.csv](evidencias/reporte_calidad.csv) ·
[captura](evidencias/capturas/2_reporte_calidad.png)):

| Dimensión | % calidad | Umbral | Estado |
|---|---|---|---|
| Completitud | 99,63 | ≥ 98 % | Verde |
| Unicidad | 99,54 | 100 % | Amarillo |
| Validez de rangos | 99,68 | ≥ 99 % | Verde |
| Validez de formato | 99,93 | ≥ 99 % | Verde |
| Integridad referencial | 99,82 | 100 % | Amarillo |
| Validez geoespacial | 98,08 | 100 % | Amarillo |
| Oportunidad | 0,01 h | < 2 h | Verde |

**Decisión: Publicar con advertencia.** Ninguna dimensión en rojo y 98,61 % de registros válidos (contrato: ≥ 98 %).
Las fórmulas de la plantilla Excel del curso llegan a la misma decisión.

*Oportunidad:* el lote es histórico (octubre 2026) y se reprocesa hoy, así que la antigüedad del dato no mide el SLA;
se mide el tiempo desde el inicio de la corrida hasta el reporte. En la corrida diaria de las 05:00 equivale a publicar
antes de las 06:00.

**Reproceso de cuarentena** ([reproceso.json](evidencias/reproceso.json)): `reprocesar_cuarentena()` toma los
registros corregidos (aquí, la corrección de formato acordada con el productor: dd/mm → ISO 8601 y coma → punto), los
vuelve a validar con las mismas reglas y carga a Silver solo los que pasan, sin tocar los válidos:
40 de 40 reprocesados, `silver.lecturas` 53 202 → 53 242, marcados `reprocesado = TRUE`.

![Validaciones geoespaciales](evidencias/capturas/3_validacion_geoespacial.png)
