"""
etl_hidrodatos.py · Código base del pipeline del caso HidroDatos (Curso 11)

Contiene la estructura completa del pipeline Bronze → Silver → Gold y las piezas de
infraestructura (conexión, marca de agua, auditoría, cliente de la API con reintentos).
Los bloques marcados con  TODO  son los que el participante completa en los laboratorios:
    Laboratorio No. 1 · extracción, Bronze, Silver idempotente y Gold
    Laboratorio No. 2 · validar_calidad() y cuarentena (ver validaciones_calidad.py)
    Laboratorio No. 3 · auditoría, alertas y orquestación (ver dags/hidrodatos_diario.py)

Configuración: copie .env.ejemplo como .env y ajuste PG_URL, API_URL y DATOS_DIR.
"""
import hashlib
import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import create_engine, text

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

PG_URL = os.environ.get("PG_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/hidrodatos")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
DATOS_DIR = Path(os.environ.get("DATOS_DIR", "../01_datasets"))
CRS_TRABAJO = 32617

engine = create_engine(PG_URL, future=True)


# ---------------------------------------------------------------------------
# Infraestructura: identificador de ejecución, marca de agua y auditoría
# ---------------------------------------------------------------------------
def nuevo_run_id(contexto=None):
    """En Airflow usa el run_id del DAG; fuera de Airflow genera un UUID."""
    if contexto and "run_id" in contexto:
        return contexto["run_id"]
    return f"manual__{datetime.now():%Y%m%dT%H%M%S}__{uuid.uuid4().hex[:6]}"


def leer_watermark(fuente):
    with engine.begin() as cx:
        return cx.execute(text("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente = :f"),
                          {"f": fuente}).scalar()


def actualizar_watermark(fuente, valor):
    """Llamar SOLO cuando la carga terminó con éxito."""
    with engine.begin() as cx:
        cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = :v, actualizado_en = now() "
                        "WHERE fuente = :f"), {"v": valor, "f": fuente})


def registrar_auditoria(run_id, task_id, inicio, estado, leidas=0, escritas=0, rechazadas=0, error=None,
                        dag_id="hidrodatos_diario"):
    with engine.begin() as cx:
        cx.execute(text("""
            INSERT INTO etl_control.auditoria_ejecucion
                   (run_id, dag_id, task_id, inicio, fin, filas_leidas, filas_escritas, filas_rechazadas, estado, mensaje_error)
            VALUES (:run_id, :dag_id, :task_id, :inicio, now(), :l, :e, :r, :estado, :error)"""),
            {"run_id": run_id, "dag_id": dag_id, "task_id": task_id, "inicio": inicio,
             "l": leidas, "e": escritas, "r": rechazadas, "estado": estado, "error": error})


def agregar_columnas_tecnicas(df, fuente, run_id):
    df = df.copy()
    df["_fuente"] = fuente
    df["_fecha_ingesta"] = pd.Timestamp.now()
    df["_id_ejecucion"] = run_id
    df["_hash_registro"] = pd.util.hash_pandas_object(df.drop(columns=["_fecha_ingesta", "_id_ejecucion"]),
                                                      index=False).astype(str)
    return df


def cargar_bronze(df, tabla):
    """Bronze conserva el dato crudo: se agrega (append), nunca se transforma."""
    df.to_sql(tabla, engine, schema="bronze", if_exists="append", index=False)
    return len(df)


# ---------------------------------------------------------------------------
# Extracción
# ---------------------------------------------------------------------------
def extraer_ordenes(**contexto):
    """F1 · carga incremental por marca de agua (updated_at)."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        wm = leer_watermark("ordenes_trabajo")
        df = pd.read_sql(text("SELECT * FROM mant.ordenes_trabajo WHERE updated_at > :wm"), engine, params={"wm": wm})
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F1", run_id), "ordenes_trabajo")
        # La marca de agua se actualiza en cargar_silver(), cuando todo terminó bien.
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n, "nuevo_watermark": str(df["updated_at"].max()) if n else None}
    except Exception as e:
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "failed", error=str(e)[:500])
        raise


def extraer_activos(**contexto):
    """F2 · carga completa del catálogo (archivo CSV semanal, sin campo de control)."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    archivo = DATOS_DIR / "F2_activos" / "activos_catalogo.csv"
    try:
        df = pd.read_csv(archivo, dtype=str)
        # TODO (Lab. 3): validar que existan las columnas esperadas antes de cargar (cambio de esquema).
        with engine.begin() as cx:
            cx.execute(text("DROP TABLE IF EXISTS bronze.activos_catalogo"))   # carga completa: reemplazo total
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F2", run_id), "activos_catalogo")
        registrar_auditoria(run_id, "extraer_activos", inicio, "success", leidas=len(df), escritas=n)
        return n
    except Exception as e:
        registrar_auditoria(run_id, "extraer_activos", inicio, "failed", error=str(e)[:500])
        raise


def _get_con_reintentos(url, params, intentos=3, espera=5, timeout=10):
    """Reintenta ante errores 5xx o de conexión, con espera exponencial."""
    for k in range(1, intentos + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            if r.status_code < 500:
                r.raise_for_status()
                return r.json()
            motivo = f"HTTP {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            motivo = type(e).__name__
        if k < intentos:
            print(f"Intento {k} fallido ({motivo}); nuevo intento en {espera * 2 ** (k - 1)} s")
            time.sleep(espera * 2 ** (k - 1))
    raise RuntimeError(f"La API no respondió después de {intentos} intentos ({motivo})")


def extraer_api(**contexto):
    """F3 · carga incremental desde la API con el parámetro ?desde= y paginación."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        wm = leer_watermark("lecturas_api")
        registros, pagina = [], 1
        while True:
            resp = _get_con_reintentos(f"{API_URL}/lecturas",
                                       {"desde": wm.strftime("%Y-%m-%dT%H:%M:%S"), "pagina": pagina, "limite": 10000})
            registros.extend(resp["datos"])
            if pagina >= resp["total_paginas"]:
                break
            pagina += 1
        df = pd.DataFrame(registros).astype(str)          # Bronze guarda el dato tal como llegó
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F3", run_id), "lecturas_api") if len(df) else 0
        # TODO (Lab. 1): ¿qué valor debe tomar la nueva marca de agua? Cuidado con las fechas futuras.
        registrar_auditoria(run_id, "extraer_api", inicio, "success", leidas=len(df), escritas=n)
        return n
    except Exception as e:
        registrar_auditoria(run_id, "extraer_api", inicio, "failed", error=str(e)[:500])
        raise


def extraer_geo(**contexto):
    """F4 y F5 · capas geoespaciales; Bronze conserva el CRS original."""
    import geopandas as gpd
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        est = gpd.read_file(DATOS_DIR / "F4_estaciones" / "estaciones.gpkg")
        sub = gpd.read_file(DATOS_DIR / "F5_subcuencas" / "subcuencas.shp")
        print("CRS F4:", est.crs, "| CRS F5:", sub.crs)
        est.to_postgis("estaciones", engine, schema="bronze", if_exists="replace")
        sub.to_postgis("subcuencas", engine, schema="bronze", if_exists="replace")
        registrar_auditoria(run_id, "extraer_geo", inicio, "success", leidas=len(est) + len(sub), escritas=len(est) + len(sub))
    except Exception as e:
        registrar_auditoria(run_id, "extraer_geo", inicio, "failed", error=str(e)[:500])
        raise


# ---------------------------------------------------------------------------
# Calidad (Laboratorio No. 2)
# ---------------------------------------------------------------------------
def enviar_a_cuarentena(rechazados, regla, motivo, run_id):
    if rechazados is None or rechazados.empty:
        return 0
    filas = [{"reg": json.dumps(r, ensure_ascii=False, default=str), "regla": regla, "motivo": motivo, "run": run_id}
             for r in rechazados.to_dict(orient="records")]
    with engine.begin() as cx:
        cx.execute(text("INSERT INTO quarantine.lecturas_rechazadas (registro_original, regla, motivo, _id_ejecucion) "
                        "VALUES (CAST(:reg AS jsonb), :regla, :motivo, :run)"), filas)
    return len(filas)


def validar_calidad(**contexto):
    """TODO (Lab. 2): aplicar el esquema de validaciones_calidad.py a las lecturas de Bronze,
    enviar los rechazados a cuarentena y devolver los válidos para Silver."""
    raise NotImplementedError("Complete validar_calidad() en el Laboratorio No. 2")


# ---------------------------------------------------------------------------
# Silver y Gold
# ---------------------------------------------------------------------------
SQL_SILVER_ORDENES = """
INSERT INTO silver.ordenes_trabajo AS s
       (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, updated_at, _id_ejecucion)
SELECT DISTINCT ON (id_orden)
       id_orden, UPPER(TRIM(id_activo)), fecha_apertura, fecha_cierre,
       UPPER(TRIM(estado)),                         -- TODO (Lab. 1): homologar 'CERRADO', 'EN_PROCESO'…
       tipo_mantenimiento, costo, updated_at, _id_ejecucion
FROM   bronze.ordenes_trabajo
WHERE  _id_ejecucion = :run_id
ORDER  BY id_orden, updated_at DESC
ON CONFLICT (id_orden) DO UPDATE
   SET estado = EXCLUDED.estado, fecha_cierre = EXCLUDED.fecha_cierre, costo = EXCLUDED.costo,
       updated_at = EXCLUDED.updated_at, _id_ejecucion = EXCLUDED._id_ejecucion;
"""


def cargar_silver(**contexto):
    """TODO (Lab. 1): completar Silver para activos, lecturas, estaciones y subcuencas
    (deduplicar, tipificar y reproyectar a EPSG:32617). Se incluye el UPSERT de órdenes."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    with engine.begin() as cx:
        n = cx.execute(text(SQL_SILVER_ORDENES), {"run_id": run_id}).rowcount
        nuevo_wm = cx.execute(text("SELECT MAX(updated_at) FROM bronze.ordenes_trabajo WHERE _id_ejecucion = :r"),
                              {"r": run_id}).scalar()
    if nuevo_wm:
        actualizar_watermark("ordenes_trabajo", nuevo_wm)
    registrar_auditoria(run_id, "cargar_silver", inicio, "success", escritas=n)


SQL_GOLD_DISPONIBILIDAD = """
DELETE FROM gold.disponibilidad_activos_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.disponibilidad_activos_diaria
       (fecha, id_activo, tipo_activo, id_subcuenca, ordenes_abiertas, ordenes_cerradas, horas_fuera_servicio, _id_ejecucion)
SELECT o.fecha_apertura::date, o.id_activo, a.tipo_activo, NULL,
       COUNT(*) FILTER (WHERE o.estado <> 'CERRADA'),
       COUNT(*) FILTER (WHERE o.estado = 'CERRADA'),
       ROUND(SUM(EXTRACT(EPOCH FROM (o.fecha_cierre - o.fecha_apertura)) / 3600.0)
             FILTER (WHERE o.tipo_mantenimiento = 'Correctivo' AND o.fecha_cierre > o.fecha_apertura)::numeric, 2),
       :run_id
FROM   silver.ordenes_trabajo o
JOIN   silver.activos a ON a.id_activo = o.id_activo
WHERE  o.fecha_apertura::date BETWEEN :desde AND :hasta
GROUP  BY o.fecha_apertura::date, o.id_activo, a.tipo_activo;
"""

SQL_GOLD_LLUVIA = """
DELETE FROM gold.lluvia_subcuenca_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.lluvia_subcuenca_diaria
       (fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones, geom, _id_ejecucion)
SELECT l.ts::date, s.id_subcuenca, s.nombre,
       ROUND(SUM(l.lluvia_mm) / NULLIF(COUNT(DISTINCT e.estacion_id), 0), 1),   -- promedio por estación
       MAX(l.nivel_m), COUNT(DISTINCT e.estacion_id), s.geom, :run_id
FROM   silver.lecturas l
JOIN   silver.estaciones e ON e.estacion_id = l.estacion_id
JOIN   silver.subcuencas s ON ST_Within(e.geom, s.geom)                       -- unión espacial
WHERE  l.ts::date BETWEEN :desde AND :hasta
GROUP  BY l.ts::date, s.id_subcuenca, s.nombre, s.geom;
"""


def construir_gold(desde="2026-10-01", hasta="2026-10-31", **contexto):
    """Reemplazo por rango de fechas (DELETE + INSERT en una transacción): idempotente.
    TODO (Lab. 1): completar id_subcuenca en la disponibilidad mediante la estación del activo."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    with engine.begin() as cx:
        for sql in (SQL_GOLD_DISPONIBILIDAD, SQL_GOLD_LLUVIA):
            for sentencia in [s for s in sql.split(";") if s.strip()]:
                cx.execute(text(sentencia), {"desde": desde, "hasta": hasta, "run_id": run_id})
    registrar_auditoria(run_id, "construir_gold", inicio, "success")


def reporte_calidad(**contexto):
    """TODO (Lab. 2): calcular los indicadores por dimensión y guardar el reporte (CSV o tabla)."""
    raise NotImplementedError("Complete reporte_calidad() en el Laboratorio No. 2")


def alerta_falla(contexto):
    """Callback de Airflow ante una falla definitiva. TODO (Lab. 3): enviar correo o mensaje de Teams."""
    ti = contexto.get("task_instance")
    print(f"ALERTA · DAG {contexto.get('dag').dag_id if contexto.get('dag') else ''} · "
          f"tarea {ti.task_id if ti else ''} falló · {contexto.get('exception')}")


if __name__ == "__main__":
    # Ejecución manual de la parte ya implementada (útil para la prueba de idempotencia)
    rid = nuevo_run_id()
    print("run_id:", rid)
    print(extraer_ordenes(run_id=rid))
    cargar_silver(run_id=rid)
    with engine.begin() as cx:
        print("silver.ordenes_trabajo:", cx.execute(text("SELECT COUNT(*) FROM silver.ordenes_trabajo")).scalar())
