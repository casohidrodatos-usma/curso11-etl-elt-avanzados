# Sesión 2 · Validación y calidad de datos en los pipelines

## Actividad 2.1 · Caza de errores en un lote de lecturas (parejas)

Extracto de F3: `recursos/01_datasets/F3_lecturas_api/muestra_actividad_2_1.csv` (cuaderno, pág. 12).
Dimensiones y umbrales según la diapositiva 5 de la Sesión 2.

| # | Problema detectado | Dimensión de calidad | Regla de validación propuesta |
|---|---|---|---|
| 1 | Ninguno (registro de referencia) | — | — |
| 2 | Registro duplicado: misma `estacion_id` y `ts` que el #1 (todos los valores iguales) | Unicidad | Clave única (`estacion_id`, `ts`): no puede repetirse; se conserva un registro |
| 3 | Lluvia negativa (-4.0 mm): físicamente imposible | Validez de rangos | 0 ≤ `lluvia_mm` ≤ 200 mm por intervalo de 15 min |
| 4 | `lluvia_mm` vacía en un campo obligatorio | Completitud | `lluvia_mm` obligatoria: no nula (`nullable=False`) |
| 5 | EST-099 no existe en el catálogo de estaciones F4 | Integridad referencial | `estacion_id` debe existir en `silver.estaciones` (catálogo F4) |
| 6 | Fecha futura (2027-01-15): la lectura aún no puede existir | Validez de rangos | `ts` no futura: `ts` ≤ fecha y hora de carga del lote |
| 7 | `ts` en dd/mm/aaaa h:mm y lluvia con coma decimal ("7,5") | Validez de formato | `ts` en ISO 8601 (AAAA-MM-DDTHH:MM:SS) y `lluvia_mm` numérica con punto decimal |
| 8 | Picos imposibles: lluvia 512 mm (> 200) y temperatura 85 °C (> 45) | Validez de rangos | `lluvia_mm` ≤ 200 mm y 10 ≤ `temp_c` ≤ 45 °C |

**Verificación:** [actividad_2_1/caza_errores.py](actividad_2_1/caza_errores.py) aplica cada regla al extracto y
confirma que cada una detecta exactamente su problema (resultado en `resultado_caza_errores.csv`):

```bash
python actividades/sesion_2/actividad_2_1/caza_errores.py
```

**En el lote completo de F3** (perfilado de la Actividad 1.3) aparecen los mismos tipos de error a mayor escala:
250 duplicados, 200 lluvias nulas, 150 negativas, 12 > 200 mm, 12 fechas futuras, 40 `ts` y 40 `lluvia_mm` con
formato inválido, y 96 lecturas de EST-099. Estas reglas son la base del contrato (2.2) y de la matriz del Lab. 2.

## Actividad 2.2 · Contrato de datos de la fuente F3 (equipos · revisión entre pares)

Contrato completo del equipo: [actividad_2_2/contrato_datos_lecturas.yaml](actividad_2_2/contrato_datos_lecturas.yaml)
(versión de la plantilla `recursos/03_plantillas/contrato_datos_lecturas.yaml`, sin `TODO`). También en la hoja
"2.2 Contrato" del libro del equipo (`entrega/llenar_2_2_contrato.py` la llena desde el YAML).

| Elemento | Definición del equipo |
|---|---|
| Dataset / versión | `lecturas_hidromet` · v1.0 |
| Productor | Unidad de Hidrometeorología de HidroDatos · API de telemetría |
| Consumidores | `gold.lluvia_subcuenca_diaria` (tablero de operaciones), centro de operaciones hídricas, equipo SIG, analítica/IA |
| Frescura (SLA) | Lecturas del día anterior disponibles antes de las 06:00 (corrida 05:00); retraso máximo 2 h |
| Volumen por lote | 3 500 a 4 200 lecturas por día (40 estaciones × 96 intervalos = 3 840) |
| Criterio de aceptación | ≥ 98 % de registros válidos, volumen en rango y ninguna dimensión en rojo |
| Acción si se incumple | Reglas críticas → `quarantine.lecturas_rechazadas`; lote retenido (no pasa a Gold), alerta al responsable y al productor, reproceso al corregir |
| Canal de cambios | Aviso 10 días hábiles antes por correo y Teams; renombrar o quitar campos exige nueva versión |

| Campo | Tipo | Obligatorio | Dominio | Severidad |
|---|---|---|---|---|
| `estacion_id` | texto (7) | Sí | `^EST-\d{3}$` y existente en F4 | Crítica |
| `ts` | timestamp ISO 8601 | Sí | No futura, múltiplo de 15 min | Crítica |
| `lluvia_mm` | decimal(6,1) | Sí | 0 a 200 mm por intervalo, punto decimal | Crítica |
| `nivel_m` | decimal(5,2) | No | 0 a 15 m | Advertencia |
| `temp_c` | decimal(4,1) | No | 10 a 45 °C | Advertencia |

Clave única: (`estacion_id`, `ts`). Severidades según la diapositiva 9: crítica → cuarentena; advertencia → pasa a
Silver y queda registrada.

**¿Son medibles y realistas los umbrales?** [actividad_2_2/verificar_contrato.py](actividad_2_2/verificar_contrato.py)
aplica el contrato al lote completo de F3:

- Lote completo: **98,59 %** de registros sin fallas críticas (53 202 de 53 962).
- Volumen diario observado: 3 768 a 3 948 lecturas (dentro de 3 500–4 200).
- % válidos por día: 96,71 a 99,09 → con el criterio ≥ 98 % **se retendría 1 de 14 días (2026-10-24)**.
- `nivel_m` real entre 1,44 y 4,30 m; `temp_c` normal entre 21 y 32 °C (10 valores extremos fuera de 10–45 °C).

Detalle en `verificacion_reglas.csv` y `verificacion_por_dia.csv`.

### Revisión entre pares (pendiente)

La diapositiva 8 pide revisar el contrato **con otro equipo**. La tabla del cuaderno (pág. 13) queda en blanco hasta
esa revisión:

| Criterio | Observación del par | Ajuste realizado |
|---|---|---|
| Las reglas son medibles y verificables | | |
| Los umbrales son realistas para el negocio | | |
| Está claro qué pasa si el lote no cumple | | |
