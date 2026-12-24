-- =====================================================================
-- Caso HidroDatos · Laboratorio No. 3 · objetos de observabilidad del equipo
-- Complementa etl_control.auditoria_ejecucion (script 01 del curso).
-- Se puede ejecutar varias veces (IF NOT EXISTS); el pipeline lo ejecuta en cada corrida del DAG.
-- =====================================================================

-- Alertas emitidas (falla definitiva de una tarea o métrica fuera de umbral).
-- Además de esta tabla, cada alerta se escribe en pipeline/logs/alertas.log y, si están configurados,
-- se envía por Teams (TEAMS_WEBHOOK_URL) o por correo (SMTP_*), ver pipeline/.env.ejemplo.
CREATE TABLE IF NOT EXISTS etl_control.alertas (
    id            BIGSERIAL PRIMARY KEY,
    fecha         TIMESTAMP NOT NULL DEFAULT now(),
    run_id        TEXT,
    dag_id        TEXT,
    task_id       TEXT,
    tipo          TEXT NOT NULL,          -- falla_tarea / metrica
    severidad     TEXT NOT NULL CHECK (severidad IN ('critica', 'advertencia')),
    mensaje       TEXT NOT NULL,
    destinatario  TEXT,
    canales       TEXT                     -- canales por los que salió (tabla, log, teams, correo)
);

-- Métricas de observabilidad por ejecución del DAG (volumen, frescura, duración, rechazo, errores)
CREATE TABLE IF NOT EXISTS etl_control.metricas_ejecucion (
    run_id     TEXT NOT NULL,
    metrica    TEXT NOT NULL,
    valor      NUMERIC,
    unidad     TEXT,
    umbral     TEXT,
    estado     TEXT CHECK (estado IN ('Verde', 'Amarillo', 'Rojo')),
    detalle    TEXT,
    fecha      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (run_id, metrica)
);

-- Resumen por ejecución a partir de la auditoría (registro de ejecuciones del cuaderno, pág. 19)
CREATE OR REPLACE VIEW etl_control.v_resumen_ejecuciones AS
SELECT run_id,
       MIN(inicio)                                                   AS inicio,
       MAX(fin)                                                      AS fin,
       ROUND(EXTRACT(EPOCH FROM MAX(fin) - MIN(inicio))::numeric / 60, 2) AS duracion_min,
       SUM(filas_leidas)     FILTER (WHERE task_id LIKE 'extraer\_%')  AS leidas,
       SUM(filas_escritas)   FILTER (WHERE task_id LIKE 'cargar\_silver\_%') AS escritas_silver,
       SUM(filas_rechazadas) FILTER (WHERE task_id = 'validar_calidad') AS rechazadas,
       COUNT(*) FILTER (WHERE estado = 'failed')                     AS intentos_fallidos,
       STRING_AGG(DISTINCT task_id, ', ') FILTER (WHERE estado = 'failed') AS tareas_con_falla
FROM   etl_control.auditoria_ejecucion
GROUP  BY run_id;
