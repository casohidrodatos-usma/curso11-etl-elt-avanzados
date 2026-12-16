# Runbook · Pipeline hidrodatos_diario

> Plantilla del Laboratorio No. 3. Complete las secciones marcadas con _TODO_. Manténgalo corto: alguien que no construyó el pipeline debe poder operarlo con este documento.

## 1. Propósito
- **Qué hace:** integra órdenes de trabajo (F1), catálogo de activos (F2), lecturas de la API (F3) y capas geoespaciales (F4, F5) en las capas Bronze → Silver → Gold de PostgreSQL/PostGIS.
- **Productos:** `gold.disponibilidad_activos_diaria`, `gold.lluvia_subcuenca_diaria`, reporte de calidad del lote.
- **Usuarios:** _TODO_

## 2. Programación y dependencias
| Elemento | Valor |
|---|---|
| DAG | `hidrodatos_diario` |
| Programación | diaria 05:00 (`0 5 * * *`), `catchup = False` |
| Reintentos | 3, cada 5 min con espera exponencial |
| Dependencias externas | PostgreSQL `hidrodatos`, API de lecturas, carpeta de archivos F2/F4/F5 |
| SLA de frescura | _TODO_ |

## 3. Operación manual
```bash
# Ejecutar ahora
airflow dags trigger hidrodatos_diario
# Reprocesar una fecha (es seguro: el pipeline es idempotente)
airflow dags backfill -s 2026-11-20 -e 2026-11-20 hidrodatos_diario
# Limpiar y reintentar solo una tarea fallida
airflow tasks clear hidrodatos_diario -t extraer_api -s 2026-11-20 -e 2026-11-20
```

## 4. Fallas frecuentes
| Síntoma | Causa probable | Qué hacer |
|---|---|---|
| `extraer_api` falla tras 3 reintentos | API caída o lenta | _TODO_ |
| `extraer_activos` falla con `KeyError` | Cambio de esquema en el CSV | _TODO_ |
| Tasa de rechazo > umbral | Lote con datos anómalos (p. ej., lluvias negativas) | _TODO_ |
| Gold sin datos del día | _TODO_ | _TODO_ |

## 5. Dónde mirar
- Logs: interfaz de Airflow → DAG → ejecución → tarea → *Log*.
- Auditoría: `SELECT * FROM etl_control.auditoria_ejecucion ORDER BY inicio DESC LIMIT 20;`
- Marca de agua: `SELECT * FROM etl_control.watermark;`
- Cuarentena: `SELECT * FROM quarantine.resumen_rechazos;`
- Reporte de calidad: _TODO (ruta o tabla)_

## 6. Contactos y escalamiento
| Nivel | Quién | Cuándo |
|---|---|---|
| 1 | _TODO_ | Falla de una tarea |
| 2 | _TODO_ | Falla que impide publicar Gold antes del SLA |
| Productor F3 | _TODO_ | Cambios de esquema o datos anómalos en la API |
