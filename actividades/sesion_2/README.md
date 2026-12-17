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

## Actividad 2.2 · Contrato de datos de la fuente F3

Plantilla: `recursos/03_plantillas/contrato_datos_lecturas.yaml` y hoja "2.2 Contrato" del libro del equipo.
