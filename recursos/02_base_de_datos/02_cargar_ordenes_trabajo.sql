-- =====================================================================
-- Caso integrador HidroDatos · Script 02: carga de la fuente F1
-- Carga 61 918 órdenes de trabajo ficticias (1 al 31 de octubre de 2026).
--
-- Ejecute desde la carpeta 02_base_de_datos (la ruta del CSV es relativa):
--   psql -d hidrodatos -f 02_cargar_ordenes_trabajo.sql
-- En pgAdmin: clic derecho en mant.ordenes_trabajo → Import/Export Data,
--   archivo datos/ordenes_trabajo.csv, formato CSV, con encabezado.
-- =====================================================================

TRUNCATE mant.ordenes_trabajo;

\copy mant.ordenes_trabajo (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, descripcion, updated_at) FROM 'datos/ordenes_trabajo.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')

UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01', actualizado_en = now()
WHERE fuente = 'ordenes_trabajo';

SELECT COUNT(*)                    AS ordenes_cargadas,
       MIN(fecha_apertura)::date   AS desde,
       MAX(fecha_apertura)::date   AS hasta,
       COUNT(DISTINCT estado)      AS formas_de_escribir_estado
FROM mant.ordenes_trabajo;
