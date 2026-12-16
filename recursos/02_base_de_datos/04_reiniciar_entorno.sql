-- =====================================================================
-- Caso integrador HidroDatos · Script 04: reinicio del entorno de práctica
-- Vacía Bronze, Silver, Gold, cuarentena y auditoría, y devuelve las marcas
-- de agua a su valor inicial. No modifica la fuente mant.ordenes_trabajo.
-- Úselo para repetir la Prueba de idempotencia desde cero:
--   psql -d hidrodatos -f 04_reiniciar_entorno.sql
-- =====================================================================

DO $$
DECLARE t record;
BEGIN
    FOR t IN SELECT schemaname, tablename FROM pg_tables WHERE schemaname = 'bronze' LOOP
        EXECUTE format('DROP TABLE IF EXISTS %I.%I CASCADE', t.schemaname, t.tablename);
    END LOOP;
END $$;

TRUNCATE silver.activos, silver.ordenes_trabajo, silver.lecturas, silver.estaciones, silver.subcuencas,
         gold.disponibilidad_activos_diaria, gold.lluvia_subcuenca_diaria,
         quarantine.lecturas_rechazadas, etl_control.auditoria_ejecucion;

UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01', actualizado_en = now();

SELECT fuente, ultimo_valor FROM etl_control.watermark ORDER BY fuente;
