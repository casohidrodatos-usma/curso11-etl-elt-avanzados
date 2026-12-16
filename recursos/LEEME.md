# Caso HidroDatos · Recursos del Curso 11

**Procesos ETL/ELT Avanzados y Calidad de Datos** · Módulo II · ITUM-USMA

Este paquete contiene los datos, la base de datos y las plantillas que usa el cuaderno de trabajo.
HidroDatos es una empresa ficticia: todos los datos son simulados y no corresponden a ninguna entidad real.
Los datos traen errores a propósito; descubrirlos es parte de los laboratorios.

## Contenido

| Carpeta | Qué contiene | Se usa en |
|---|---|---|
| `01_datasets/F1_ordenes_trabajo` | Nota: F1 vive en PostgreSQL (ver `02_base_de_datos`) | Act. 1.3, Lab. 1 |
| `01_datasets/F2_activos` | `activos_catalogo.csv` (1 560 filas) y `activos_catalogo_v2_esquema_cambiado.csv` | Act. 1.3, Lab. 1, Lab. 3 |
| `01_datasets/F3_lecturas_api` | `lecturas_api.csv` (53 962 lecturas), `api_lecturas_mock.py` (API simulada) y `muestra_actividad_2_1.csv` | Act. 1.3, 2.1, Lab. 1–3 |
| `01_datasets/F4_estaciones` | `estaciones.gpkg` · 40 estaciones · EPSG:32617 | Act. 1.3, Lab. 1–2 |
| `01_datasets/F5_subcuencas` | `subcuencas.shp` (+ .dbf .shx .prj .cpg) · 12 subcuencas · EPSG:4326 | Act. 1.3, Lab. 1–2 |
| `02_base_de_datos` | Scripts SQL para crear, cargar, simular cambios y reiniciar | Lab. 1–3 |
| `03_plantillas` | Libro Excel con las plantillas de todas las actividades, contrato de datos (YAML) y runbook (Markdown) | Todas |
| `04_codigo_base` | Esqueleto del pipeline, esquema de validación y DAG de Airflow | Lab. 1–3 |

## Preparación del entorno (una sola vez)

**Requisitos:** PostgreSQL 14 o superior con PostGIS, Python 3.10 o superior, QGIS (opcional, para ver las capas).

```bash
# 1. Base de datos (ejecutar desde la carpeta 02_base_de_datos)
createdb hidrodatos
psql -d hidrodatos -f 01_crear_base_hidrodatos.sql
psql -d hidrodatos -f 02_cargar_ordenes_trabajo.sql      # carga 61 918 órdenes

# 2. Entorno de Python (desde 04_codigo_base)
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.ejemplo .env                 # edite usuario y contraseña en PG_URL

# 3. API simulada de lecturas (dejar abierta en otra terminal)
cd ../01_datasets/F3_lecturas_api
python api_lecturas_mock.py                    # http://localhost:8000
```

La API solo usa la biblioteca estándar de Python. Pruebe en el navegador: `http://localhost:8000/salud`.

### Endpoints de la API

| Endpoint | Parámetros |
|---|---|
| `GET /salud` | — |
| `GET /estaciones` | — |
| `GET /lecturas` | `desde` (ISO, exclusivo), `hasta`, `pagina`, `limite` (máx. 10 000) |
| `GET /estaciones/{id}/lecturas` | igual que `/lecturas` |

Respuesta paginada: `{pagina, limite, total_registros, total_paginas, datos: [...]}`.

### Modos de falla (Laboratorio No. 3)

```bash
python api_lecturas_mock.py --modo error500       # siempre responde 500
python api_lecturas_mock.py --modo intermitente   # 503 en la mitad de las llamadas
python api_lecturas_mock.py --modo lento          # tarda 15 s en responder
python api_lecturas_mock.py --modo negativos      # 30 % de lluvias negativas
python api_lecturas_mock.py --modo esquema        # renombra lluvia_mm a precip_mm
```

## Scripts de la base de datos

| Script | Para qué |
|---|---|
| `01_crear_base_hidrodatos.sql` | Crea los esquemas `mant`, `bronze`, `silver`, `gold`, `etl_control` y `quarantine`. Se puede volver a ejecutar (borra y recrea) |
| `02_cargar_ordenes_trabajo.sql` | Carga F1 en `mant.ordenes_trabajo` con `\copy`. En pgAdmin, use *Import/Export* con el archivo `datos/ordenes_trabajo.csv` |
| `03_simular_cambios_incrementales.sql` | Agrega 10 órdenes y modifica 25: la siguiente carga incremental debe leer **35 filas** |
| `04_reiniciar_entorno.sql` | Vacía Bronze, Silver, Gold, cuarentena y auditoría, y reinicia las marcas de agua |

## Leer las capas en Python

```python
import geopandas as gpd
est = gpd.read_file("01_datasets/F4_estaciones/estaciones.gpkg")
sub = gpd.read_file("01_datasets/F5_subcuencas/subcuencas.shp")
print(est.crs, sub.crs)   # ¿coinciden?
```

## Entrega

Guarde por equipo el libro de plantillas completado, el código y el contrato/runbook, y súbalos al canal del curso.
