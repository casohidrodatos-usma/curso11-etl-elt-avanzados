# Sesión 1 · Diseño e implementación avanzada de procesos ETL/ELT

## Actividad 1.2 · ¿ETL o ELT? Decisiones de diseño por escenario (parejas)

Propuesta para discutir en el equipo:

| Escenario | ¿ETL o ELT? | Patrón de carga | Justificación |
|---|---|---|---|
| a. Órdenes de trabajo F1 (2 M, cambian de estado) | ELT | Incremental por marca de agua (`updated_at`) + UPSERT por `id_orden` | Volumen alto: recargar todo es inviable. `updated_at` captura nuevas órdenes y cambios de estado; el UPSERT hace la carga idempotente. |
| b. Lecturas de 40 estaciones cada 15 min (API `?desde=`) | ELT | Incremental por marca de agua (`ts`) | ~3 840 lecturas/día que solo se agregan; la API filtra por fecha. Crudo a Bronze, limpieza en Silver. |
| c. Contratistas con datos personales | ETL | Incremental (o completa si el volumen es bajo) | Restricción de seguridad: enmascarar/seudonimizar antes de llegar al destino. |
| d. JSON de sensores con esquema cambiante | ELT | Incremental por fecha de ingesta | Se guarda el JSON tal cual (JSONB) en Bronze y se modela después (schema-on-read). |
| e. Sistema con log de transacciones y borrados | ELT | CDC basado en log | La marca de agua no detecta borrados; el log captura insert/update/delete en orden. |

**Síntesis**

| Criterio | ETL | ELT |
|---|---|---|
| ¿Dónde se transforma? | Motor intermedio, antes de cargar | Dentro del destino con SQL, después de cargar el crudo |
| Ventaja principal | Solo llega dato limpio y seguro | Conserva el crudo: se reprocesa sin reextraer |
| Riesgo o limitación | Si la transformación falla hay que reextraer | Datos sensibles crudos en el destino; más almacenamiento |
| Úselo cuando… | Hay datos regulados o el destino es limitado | Hay gran volumen, destino potente o esquemas cambiantes |

**Pregunta guía:** ELT, porque el crudo queda en Bronze y Silver/Gold se regeneran desde allí.

## Actividad 1.3 · Perfilado de fuentes (equipos)

Carpeta [actividad_1_3](actividad_1_3/):

- `actividad_1_3_perfilado.ipynb`: notebook con el código de apoyo del cuaderno (pandas/GeoPandas), **ejecutado** con sus
  resultados guardados (pandas 3, GeoPandas 1.x, Python 3.13).
- `perfilado_fuentes.py`: misma lógica solo con la biblioteca estándar de Python (sirve sin el entorno instalado).
  Ejecutar: `python actividades/sesion_1/actividad_1_3/perfilado_fuentes.py`
- `perfil_fuentes.md` / `perfil_fuentes.json`: resultados.

Hallazgos principales:

| Fuente | Hallazgo | Impacto en el diseño |
|---|---|---|
| F1 | `estado` escrito de 10 formas (CERRADA/Cerrada/CERRADO/en_proceso…); 1 238 cerradas sin `fecha_cierre`; 52 cierres antes de la apertura; 40 costos negativos | Homologar estados y validar fechas en Silver |
| F2 | 60 `id_activo` duplicados (45 filas idénticas); `tipo` en 22 variantes (26 con espacios al final); 31 `fecha_instalacion` en dd/mm/aaaa; la v2 renombra `id_activo`→`codigo_activo` y `tipo`→`tipo_activo` | Deduplicar, `strip()` y normalizar tipos, fechas a ISO 8601, validar columnas antes de cargar |
| F3 | 250 duplicados (`estacion_id`+`ts`); 150 lluvias negativas, 12 > 200 mm (hasta 999); temp -20 a 99,9 °C; 12 lecturas futuras (2027); EST-099 no existe en F4; **40 `lluvia_mm` con coma decimal** (la columna llega como texto) y **40 `ts` en dd/mm/aaaa h:mm** | Normalizar formatos en Silver, reglas de rango, marca de agua sin fechas futuras, cuarentena |
| F4 | EPSG:32617; EST-040 en (0,0); EST-038 fuera de todas las subcuencas | Excluir o enviar a cuarentena antes del cruce espacial |
| F5 | EPSG:4326 (distinto a F4); SC-07 con autointersección; la clave se trunca a `id_subcuen` en el .dbf | Reproyectar a 32617 y reparar geometrías (`make_valid`) en Silver |
