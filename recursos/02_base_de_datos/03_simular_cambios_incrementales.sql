-- =====================================================================
-- Caso integrador HidroDatos · Script 03: simulación de cambios en F1
-- Úselo en la Prueba de idempotencia del Laboratorio No. 1 (ejecución 3):
--   * inserta 10 órdenes nuevas (1 de noviembre de 2026)
--   * cierra 25 órdenes que estaban abiertas o en proceso
-- Todas las filas afectadas quedan con updated_at = now(), por lo que la
-- siguiente carga incremental debe leer exactamente 35 registros.
--   psql -d hidrodatos -f 03_simular_cambios_incrementales.sql
-- =====================================================================

BEGIN;

INSERT INTO mant.ordenes_trabajo
       (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, descripcion, updated_at)
SELECT (SELECT MAX(id_orden) FROM mant.ordenes_trabajo) + g,
       'ACT-' || LPAD((g * 137 % 1500 + 1)::text, 4, '0'),
       TIMESTAMP '2026-11-01 07:00' + g * INTERVAL '23 minutes',
       NULL,
       'ABIERTA',
       CASE WHEN g % 2 = 0 THEN 'Correctivo' ELSE 'Preventivo' END,
       NULL,
       'Orden creada en la simulación incremental',
       now()
FROM generate_series(1, 10) AS g;

UPDATE mant.ordenes_trabajo o
SET    estado       = 'CERRADA',
       fecha_cierre = o.fecha_apertura + INTERVAL '6 hours',
       costo        = 480.00,
       updated_at   = now()
WHERE  o.id_orden IN (
        SELECT id_orden FROM mant.ordenes_trabajo
        WHERE  UPPER(TRIM(estado)) IN ('ABIERTA', 'EN PROCESO', 'EN_PROCESO')
          AND  fecha_apertura < TIMESTAMP '2026-11-01'
        ORDER  BY id_orden
        LIMIT  25);

COMMIT;

SELECT COUNT(*) AS filas_con_cambios_recientes
FROM   mant.ordenes_trabajo
WHERE  updated_at > now() - INTERVAL '5 minutes';
