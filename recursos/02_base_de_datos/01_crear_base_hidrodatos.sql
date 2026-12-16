-- =====================================================================
-- Caso integrador HidroDatos · Curso 11 Procesos ETL/ELT Avanzados y Calidad de Datos
-- Script 01: estructura de la base de datos hidrodatos (PostgreSQL 14+ con PostGIS 3+)
-- Datos ficticios con fines didácticos.
--
-- Uso (desde esta carpeta):
--   createdb hidrodatos
--   psql -d hidrodatos -f 01_crear_base_hidrodatos.sql
-- El script se puede ejecutar varias veces: elimina y vuelve a crear los esquemas.
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS postgis;

DROP SCHEMA IF EXISTS mant, bronze, silver, gold, etl_control, quarantine CASCADE;

-- ---------------------------------------------------------------------
-- Fuente F1: sistema de mantenimiento (sistema transaccional de origen)
-- ---------------------------------------------------------------------
CREATE SCHEMA mant;
COMMENT ON SCHEMA mant IS 'F1 - Sistema de mantenimiento (origen). Solo lectura para el pipeline.';

CREATE TABLE mant.ordenes_trabajo (
    id_orden            BIGINT PRIMARY KEY,
    id_activo           TEXT,
    fecha_apertura      TIMESTAMP NOT NULL,
    fecha_cierre        TIMESTAMP,
    estado              TEXT,
    tipo_mantenimiento  TEXT,
    costo               NUMERIC(12,2),
    descripcion         TEXT,
    updated_at          TIMESTAMP NOT NULL
);
CREATE INDEX ix_ordenes_updated_at ON mant.ordenes_trabajo (updated_at);
COMMENT ON COLUMN mant.ordenes_trabajo.updated_at IS 'Campo de control para la carga incremental (marca de agua).';

-- ---------------------------------------------------------------------
-- Capas del lakehouse
-- ---------------------------------------------------------------------
CREATE SCHEMA bronze;
COMMENT ON SCHEMA bronze IS 'Dato crudo tal como llega de la fuente + columnas técnicas (_fuente, _fecha_ingesta, _id_ejecucion, _hash_registro). Las tablas las crea el pipeline.';

CREATE SCHEMA silver;
COMMENT ON SCHEMA silver IS 'Datos limpios, tipificados, deduplicados y validados; geometrías en EPSG:32617.';

CREATE TABLE silver.activos (
    id_activo          TEXT PRIMARY KEY,
    nombre             TEXT,
    tipo_activo        TEXT,
    ubicacion_id       TEXT,
    fecha_instalacion  DATE,
    criticidad         TEXT,
    _id_ejecucion      TEXT,
    _fecha_carga       TIMESTAMP DEFAULT now()
);

CREATE TABLE silver.ordenes_trabajo (
    id_orden            BIGINT PRIMARY KEY,
    id_activo           TEXT,
    fecha_apertura      TIMESTAMP,
    fecha_cierre        TIMESTAMP,
    estado              TEXT,
    tipo_mantenimiento  TEXT,
    costo               NUMERIC(12,2),
    updated_at          TIMESTAMP,
    _id_ejecucion       TEXT,
    _fecha_carga        TIMESTAMP DEFAULT now()
);

CREATE TABLE silver.lecturas (
    estacion_id    TEXT NOT NULL,
    ts             TIMESTAMP NOT NULL,
    lluvia_mm      NUMERIC(6,1),
    nivel_m        NUMERIC(6,2),
    temp_c         NUMERIC(4,1),
    _id_ejecucion  TEXT,
    _fecha_carga   TIMESTAMP DEFAULT now(),
    PRIMARY KEY (estacion_id, ts)
);

CREATE TABLE silver.estaciones (
    estacion_id   TEXT PRIMARY KEY,
    nombre        TEXT,
    tipo          TEXT,
    elevacion_m   NUMERIC(7,1),
    activa        BOOLEAN,
    geom          geometry(Point, 32617)
);
CREATE INDEX ix_estaciones_geom ON silver.estaciones USING GIST (geom);

CREATE TABLE silver.subcuencas (
    id_subcuenca  TEXT PRIMARY KEY,
    nombre        TEXT,
    cod_cuenca    TEXT,
    area_km2      NUMERIC(10,2),
    geom          geometry(MultiPolygon, 32617)
);
CREATE INDEX ix_subcuencas_geom ON silver.subcuencas USING GIST (geom);

CREATE SCHEMA gold;
COMMENT ON SCHEMA gold IS 'Productos de datos para consumo (BI, IA/ML, SIG).';

CREATE TABLE gold.disponibilidad_activos_diaria (
    fecha                 DATE NOT NULL,
    id_activo             TEXT NOT NULL,
    tipo_activo           TEXT,
    id_subcuenca          TEXT,
    ordenes_abiertas      INTEGER,
    ordenes_cerradas      INTEGER,
    horas_fuera_servicio  NUMERIC(8,2),
    _id_ejecucion         TEXT,
    PRIMARY KEY (fecha, id_activo)
);

CREATE TABLE gold.lluvia_subcuenca_diaria (
    fecha               DATE NOT NULL,
    id_subcuenca        TEXT NOT NULL,
    nombre              TEXT,
    lluvia_acumulada_mm NUMERIC(8,1),
    nivel_max_m         NUMERIC(6,2),
    n_estaciones        INTEGER,
    geom                geometry(MultiPolygon, 32617),
    _id_ejecucion       TEXT,
    PRIMARY KEY (fecha, id_subcuenca)
);

-- ---------------------------------------------------------------------
-- Control del pipeline: marca de agua y auditoría
-- ---------------------------------------------------------------------
CREATE SCHEMA etl_control;

CREATE TABLE etl_control.watermark (
    fuente          TEXT PRIMARY KEY,
    ultimo_valor    TIMESTAMP NOT NULL,
    actualizado_en  TIMESTAMP DEFAULT now()
);
INSERT INTO etl_control.watermark (fuente, ultimo_valor) VALUES
    ('ordenes_trabajo', '1900-01-01'),
    ('lecturas_api',    '1900-01-01');

CREATE TABLE etl_control.auditoria_ejecucion (
    id                BIGSERIAL PRIMARY KEY,
    run_id            TEXT NOT NULL,
    dag_id            TEXT,
    task_id           TEXT,
    inicio            TIMESTAMP,
    fin               TIMESTAMP,
    filas_leidas      INTEGER,
    filas_escritas    INTEGER,
    filas_rechazadas  INTEGER,
    estado            TEXT CHECK (estado IN ('running', 'success', 'failed', 'skipped')),
    mensaje_error     TEXT
);
CREATE INDEX ix_auditoria_run ON etl_control.auditoria_ejecucion (run_id);

-- ---------------------------------------------------------------------
-- Zona de cuarentena (Laboratorio No. 2)
-- ---------------------------------------------------------------------
CREATE SCHEMA quarantine;

CREATE TABLE quarantine.lecturas_rechazadas (
    id                 BIGSERIAL PRIMARY KEY,
    registro_original  JSONB NOT NULL,
    regla              TEXT NOT NULL,
    motivo             TEXT,
    _id_ejecucion      TEXT,
    fecha              TIMESTAMP DEFAULT now(),
    reprocesado        BOOLEAN DEFAULT FALSE
);

-- Vista de apoyo para el reporte de calidad
CREATE VIEW quarantine.resumen_rechazos AS
SELECT _id_ejecucion, regla, COUNT(*) AS registros
FROM quarantine.lecturas_rechazadas
GROUP BY _id_ejecucion, regla;

\echo 'Estructura de hidrodatos creada. Siguiente paso: psql -d hidrodatos -f 02_cargar_ordenes_trabajo.sql'
