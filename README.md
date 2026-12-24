# Curso 11 · Procesos ETL/ELT Avanzados y Calidad de Datos

Espacio colaborativo del equipo para las actividades prácticas, los laboratorios y el proyecto final del
**Curso 11** (Módulo II: Arquitectura, Integración y Gobierno de Datos) del Diplomado Profesional en
Ingeniería de Datos SIG.

> **Lea primero la guía oficial del curso: [recursos/LEEME.md](recursos/LEEME.md).**
> Las instrucciones del profesor, del cuaderno de trabajo y del LEEME tienen prioridad sobre todo lo demás.
> Este README solo explica cómo trabajamos en equipo en GitHub (ramas, pull requests, permisos), que son
> convenciones del equipo y no requisitos del curso.

Todas las prácticas usan el caso integrador **HidroDatos**, una organización ficticia. Los datos son simulados
y traen errores a propósito; descubrirlos es parte del trabajo.

> El **cuaderno de trabajo es individual**: cada integrante completa su propia versión fuera de este repositorio.
> Aquí va solo el trabajo práctico que construimos juntos (código, SQL, notebooks, resultados y documentación).

## Guía para la revisión

| Entregable | Dónde está |
|---|---|
| **Video de sustentación del Proyecto Final** (8 min) | [Release "Video de sustentación"](https://github.com/casohidrodatos-usma/curso11-etl-elt-avanzados/releases/tag/sustentacion-proyecto-final) |
| **Proyecto Final**: ficha, diagrama, lista de entregables y guía de sustentación | [proyecto_final/README.md](proyecto_final/README.md) |
| Actividades 1.3, 2.1, 2.2 y 3.1 | [actividades/](actividades) (una carpeta por sesión) |
| Laboratorio No. 1 · Pipeline multifuente Bronze → Silver → Gold | [laboratorios/lab1_pipeline/](laboratorios/lab1_pipeline) |
| Laboratorio No. 2 · Calidad, cuarentena y validación geoespacial | [laboratorios/lab2_calidad/](laboratorios/lab2_calidad) |
| Laboratorio No. 3 · Orquestación con Airflow, auditoría, linaje y runbook | [laboratorios/lab3_orquestacion/](laboratorios/lab3_orquestacion) |
| Código del pipeline, DAG y SQL | [pipeline/](pipeline) |
| Libro de plantillas del equipo (incluye la bitácora técnica) | [entrega/Equipo_X_Plantillas_HidroDatos.xlsx](entrega/Equipo_X_Plantillas_HidroDatos.xlsx) |

## Estructura

```
recursos/                   Material entregado por el curso (no se modifica)
  01_datasets/              F2 activos (CSV), F3 lecturas (CSV + API simulada), F4 estaciones (GPKG), F5 subcuencas (SHP)
  02_base_de_datos/         Scripts SQL de la base hidrodatos y datos de F1 (órdenes de trabajo)
  03_plantillas/            Plantillas Excel, contrato de datos (YAML) y runbook
  04_codigo_base/           Esqueleto del pipeline, validaciones y DAG de Airflow
  LEEME.md                  Guía de instalación del entorno
actividades/
  sesion_1/                 1.2 decisiones ETL/ELT · 1.3 perfilado de fuentes
  sesion_2/                 2.1 caza de errores · 2.2 contrato de datos
  sesion_3/                 3.1 diseño del DAG
laboratorios/
  lab1_pipeline/            Lab. 1 · Pipeline ETL/ELT multifuente (20 %)
  lab2_calidad/             Lab. 2 · Validación y calidad de datos (20 %)
  lab3_orquestacion/        Lab. 3 · Orquestación, trazabilidad y monitoreo (20 %)
pipeline/                   Código de trabajo del equipo (copia del código base con los TODO resueltos)
proyecto_final/             Flujo de integración del Proyecto Aplicado Integrador (30 %)
entrega/                    Libro de plantillas del equipo (Equipo_X_Plantillas_HidroDatos.xlsx) y scripts que lo llenan
```

### Entrega (según recursos/LEEME.md)

Por equipo se entrega el **libro de plantillas completado**, el **código** y el **contrato/runbook**, subidos al canal
del curso. El libro del equipo está en `entrega/` y se llena con los scripts `entrega/llenar_*.py`, que escriben
solo sus celdas: lo que se escriba a mano en Excel en otras celdas se conserva. Cerrar el libro en Excel antes de
ejecutar un script.

## Calendario

| Sesión | Fecha | Tema | Entregable |
|---|---|---|---|
| 1 | 12 dic 2026 | Diseño e implementación avanzada de procesos ETL/ELT | Laboratorio No. 1 |
| 2 | 16 dic 2026 | Validación y calidad de datos | Laboratorio No. 2 |
| 3 | 19 dic 2026 | Orquestación, trazabilidad y monitoreo | Laboratorio No. 3 y proyecto final |

## Preparar el entorno (una vez por integrante)

Requisitos: PostgreSQL 14+ con PostGIS, Python 3.10+, Git. QGIS es opcional.

```bash
git clone https://github.com/casohidrodatos-usma/curso11-etl-elt-avanzados.git
cd curso11-etl-elt-avanzados

# Base de datos
cd recursos/02_base_de_datos
createdb hidrodatos
psql -d hidrodatos -f 01_crear_base_hidrodatos.sql
psql -d hidrodatos -f 02_cargar_ordenes_trabajo.sql

# Python
cd ../04_codigo_base
python -m venv .venv
.venv\Scripts\activate            # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
copy .env.ejemplo .env            # Linux/macOS: cp; luego edite usuario y contraseña de PG_URL
```

Los detalles (API simulada, modos de falla) están en [recursos/LEEME.md](recursos/LEEME.md).

## Cómo trabajamos

1. **Antes de empezar**, actualice su copia: `git pull`.
2. **Cree una rama** por tarea: `git checkout -b lab1/extraccion-api` (formato `actividad-o-lab/tema`).
3. Haga commits pequeños con mensajes claros: `git commit -m "Lab1: carga incremental de F3 por marca de agua"`.
4. Suba la rama (`git push -u origin <rama>`) y abra un **pull request** hacia `main`.
5. **Al menos otro integrante revisa** el pull request antes de unirlo.
6. Use **Issues** para repartir tareas y registrar dudas o hallazgos en los datos.

Reglas:
- Nunca suba el archivo `.env` ni contraseñas. Use `.env.ejemplo` como referencia.
- No modifique `recursos/`: es el material original del curso. Trabaje en `pipeline/`, `actividades/`, `laboratorios/` o `proyecto_final/`.
- Los resultados que se pueden regenerar (CSV grandes, logs) no se suben; deje el script que los produce.

## Acceso

El repositorio pertenece a la organización [casohidrodatos-usma](https://github.com/casohidrodatos-usma).
Las invitaciones se envían al **correo universitario**; al aceptarla, cada persona entra con su cuenta de GitHub
(o crea una con ese correo).

| Equipo en GitHub | Quiénes | Permiso en el repositorio |
|---|---|---|
| `equipo-curso11` | Integrantes del equipo | Escritura: ramas, commits y pull requests |
| `docentes` | Facilitador del curso | Revisión: ver, comentar y revisar pull requests, gestionar issues |

## Equipo

| Integrante | Usuario GitHub | Rol en el equipo |
|---|---|---|
| _por definir_ | | |
