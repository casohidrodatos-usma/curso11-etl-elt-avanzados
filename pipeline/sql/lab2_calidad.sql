-- =====================================================================
-- Caso HidroDatos · Laboratorio No. 2 · objetos de calidad del equipo
-- Complementa recursos/02_base_de_datos/01_crear_base_hidrodatos.sql, que ya crea
-- quarantine.lecturas_rechazadas y la vista quarantine.resumen_rechazos.
-- Se puede ejecutar varias veces (IF NOT EXISTS); el pipeline lo ejecuta al iniciar.
-- =====================================================================

-- Reglas de ADVERTENCIA: el registro pasa a Silver y la falla queda registrada aquí
CREATE TABLE IF NOT EXISTS quarantine.lecturas_advertencias (
    id                 BIGSERIAL PRIMARY KEY,
    registro_original  JSONB NOT NULL,
    regla              TEXT NOT NULL,
    motivo             TEXT,
    _id_ejecucion      TEXT,
    fecha              TIMESTAMP DEFAULT now()
);

-- Validaciones geoespaciales de F4 y F5 (críticas y advertencias) y la acción tomada
CREATE TABLE IF NOT EXISTS quarantine.geometrias_rechazadas (
    id                 BIGSERIAL PRIMARY KEY,
    capa               TEXT NOT NULL,            -- F4 estaciones / F5 subcuencas
    id_objeto          TEXT NOT NULL,
    regla              TEXT NOT NULL,
    severidad          TEXT NOT NULL,
    motivo             TEXT,
    accion             TEXT,
    geometria_original geometry,
    _id_ejecucion      TEXT,
    fecha              TIMESTAMP DEFAULT now()
);

-- Indicadores por dimensión de cada ejecución (entrada del reporte de calidad)
CREATE TABLE IF NOT EXISTS etl_control.metricas_calidad (
    run_id     TEXT NOT NULL,
    dimension  TEXT NOT NULL,
    reglas     TEXT,
    total      INTEGER,
    validos    INTEGER,
    nota       TEXT,
    PRIMARY KEY (run_id, dimension)
);

-- Reporte de calidad del lote con semáforo y decisión
CREATE TABLE IF NOT EXISTS etl_control.reporte_calidad (
    run_id     TEXT NOT NULL,
    dimension  TEXT NOT NULL,
    reglas     TEXT,
    total      NUMERIC,
    validos    NUMERIC,
    valor      NUMERIC,          -- % de calidad (0-100) o, para oportunidad, horas de retraso
    umbral     TEXT,
    estado     TEXT CHECK (estado IN ('Verde', 'Amarillo', 'Rojo')),
    decision   TEXT,
    fecha      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (run_id, dimension)
);

-- Lecturas que superaron las reglas críticas en la ejecución (entrada de cargar_silver_lecturas)
CREATE TABLE IF NOT EXISTS silver.stg_lecturas_validas (
    estacion_id    TEXT NOT NULL,
    ts             TIMESTAMP NOT NULL,
    lluvia_mm      NUMERIC(6,1),
    nivel_m        NUMERIC(6,2),
    temp_c         NUMERIC(4,1),
    _id_ejecucion  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_stg_lecturas_run ON silver.stg_lecturas_validas (_id_ejecucion);
