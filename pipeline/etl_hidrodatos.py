"""
etl_hidrodatos.py · Pipeline del caso HidroDatos (Curso 11) · versión del equipo

Parte del código base del curso (recursos/04_codigo_base/etl_hidrodatos.py) y completa los bloques TODO del
Laboratorio No. 1 (cuaderno, págs. 9-11):

    1. Prepare la base           -> recursos/02_base_de_datos/01 y 02 (esquemas y etl_control.watermark)
    2. Extraiga                  -> F2 completa; F1 incremental (updated_at); F3 incremental (?desde=); F4 y F5 GeoPandas
    3. Cargue en Bronze          -> sin transformar + _fuente, _fecha_ingesta, _id_ejecucion, _hash_registro
    4. Transforme a Silver       -> tipos, nombres y estados estandarizados, fechas ISO 8601, deduplicación por clave,
                                    reproyección a EPSG:32617
    5. Construya Gold            -> gold.disponibilidad_activos_diaria y gold.lluvia_subcuenca_diaria (unión espacial)
    6. Idempotencia              -> UPSERT (INSERT ... ON CONFLICT) por clave natural; Gold por reemplazo de rango de fechas
    7. Maneje errores            -> try/except por fuente, reintento con espera para la API, registro y continuación
    8. Marca de agua             -> se actualiza solo cuando la carga a Silver de esa fuente terminó con éxito

Los bloques de los Laboratorios No. 2 (validar_calidad, reporte_calidad) y No. 3 (alertas, DAG) se completan después.

Uso (desde la carpeta pipeline/, con el .env configurado):
    python etl_hidrodatos.py                  # ejecuta el pipeline completo
"""
import hashlib
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import create_engine, text

AQUI = Path(__file__).resolve().parent

try:
    from dotenv import load_dotenv
    load_dotenv(AQUI / ".env")
except ImportError:
    pass

PG_URL = os.environ.get("PG_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/hidrodatos")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
_datos = Path(os.environ.get("DATOS_DIR", "../recursos/01_datasets"))
# resolve(): rutas absolutas cortas (la carpeta de OneDrive supera el límite de 260 caracteres con '..')
DATOS_DIR = (_datos if _datos.is_absolute() else AQUI / _datos).resolve()
CRS_TRABAJO = 32617

engine = create_engine(PG_URL, future=True, connect_args={"application_name": "hidrodatos_etl"})

# Registro técnico del pipeline (además de la tabla de auditoría): sirve aunque la base de datos no responda
(AQUI / "logs").mkdir(exist_ok=True)
log = logging.getLogger("hidrodatos")
if not log.handlers:
    log.setLevel(logging.INFO)
    _fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for _h in (logging.FileHandler(AQUI / "logs" / "pipeline.log", encoding="utf-8"), logging.StreamHandler()):
        _h.setFormatter(_fmt)
        log.addHandler(_h)


# ---------------------------------------------------------------------------
# Infraestructura: identificador de ejecución, marca de agua y auditoría
# ---------------------------------------------------------------------------
def nuevo_run_id(contexto=None):
    """En Airflow usa el run_id del DAG; fuera de Airflow genera un identificador manual."""
    if contexto and "run_id" in contexto:
        return contexto["run_id"]
    return f"manual__{datetime.now():%Y%m%dT%H%M%S}__{uuid.uuid4().hex[:6]}"


def leer_watermark(fuente):
    with engine.begin() as cx:
        return cx.execute(text("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente = :f"),
                          {"f": fuente}).scalar()


def actualizar_watermark(fuente, valor, cx=None):
    """Llamar SOLO cuando la carga terminó con éxito. Si se pasa cx, se hace en la misma transacción."""
    sql = text("UPDATE etl_control.watermark SET ultimo_valor = :v, actualizado_en = now() WHERE fuente = :f")
    if cx is not None:
        cx.execute(sql, {"v": valor, "f": fuente})
    else:
        with engine.begin() as c:
            c.execute(sql, {"v": valor, "f": fuente})


def registrar_auditoria(run_id, task_id, inicio, estado, leidas=0, escritas=0, rechazadas=0, error=None,
                        dag_id="hidrodatos_diario"):
    log.info("%s · %s · %s · leídas=%s escritas=%s rechazadas=%s%s", run_id, task_id, estado, leidas, escritas,
             rechazadas, f" · error: {error}" if error else "")
    try:
        with engine.begin() as cx:
            cx.execute(text("""
                INSERT INTO etl_control.auditoria_ejecucion
                       (run_id, dag_id, task_id, inicio, fin, filas_leidas, filas_escritas, filas_rechazadas, estado, mensaje_error)
                VALUES (:run_id, :dag_id, :task_id, :inicio, now(), :l, :e, :r, :estado, :error)"""),
                {"run_id": run_id, "dag_id": dag_id, "task_id": task_id, "inicio": inicio,
                 "l": leidas, "e": escritas, "r": rechazadas, "estado": estado, "error": error})
    except Exception as e:  # la base puede no estar disponible (p. ej., caída de conexión)
        log.error("No se pudo registrar la auditoría en la base (%s); queda solo en logs/pipeline.log",
                  type(e).__name__)


def _hash_filas(df):
    """Huella de cada registro tal como llegó (sin columnas técnicas). Las geometrías se convierten a WKB."""
    base = pd.DataFrame(df).copy()   # DataFrame simple (no GeoDataFrame) para poder reemplazar la geometría por texto
    if "geometry" in base.columns:
        base["geometry"] = [g.wkb_hex if g is not None else None for g in base["geometry"]]
    texto = base.apply(lambda fila: "|".join("" if pd.isna(v) else str(v) for v in fila), axis=1)
    return texto.map(lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest())


def agregar_columnas_tecnicas(df, fuente, run_id):
    df = df.copy()
    hashes = _hash_filas(df)
    df["_fuente"] = fuente
    df["_fecha_ingesta"] = pd.Timestamp.now()
    df["_id_ejecucion"] = run_id
    df["_hash_registro"] = hashes
    return df


def cargar_bronze(df, tabla):
    """Bronze conserva el dato crudo: se agrega (append), nunca se transforma."""
    df.to_sql(tabla, engine, schema="bronze", if_exists="append", index=False)
    return len(df)


def _parse_ts(serie):
    """Convierte texto a fecha aceptando los dos formatos vistos en las fuentes (ISO 8601 y dd/mm/aaaa)."""
    s = serie.astype("string").str.strip()
    iso = pd.to_datetime(s, format="ISO8601", errors="coerce")
    dmy = pd.to_datetime(s, format="%d/%m/%Y %H:%M", errors="coerce")
    dmy_fecha = pd.to_datetime(s, format="%d/%m/%Y", errors="coerce")
    return iso.fillna(dmy).fillna(dmy_fecha)


def _a_numero(serie):
    """Texto a número: acepta coma decimal ('7,5') y trata 'None'/'nan'/'' como nulo."""
    s = serie.astype("string").str.strip().replace({"None": pd.NA, "nan": pd.NA, "NaN": pd.NA, "": pd.NA})
    return pd.to_numeric(s.str.replace(",", ".", regex=False), errors="coerce")


# ---------------------------------------------------------------------------
# Extracción (pasos 2 y 3)
# ---------------------------------------------------------------------------
def extraer_ordenes(**contexto):
    """F1 · carga incremental por marca de agua (updated_at)."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        wm = leer_watermark("ordenes_trabajo")
        df = pd.read_sql(text("SELECT * FROM mant.ordenes_trabajo WHERE updated_at > :wm"), engine, params={"wm": wm})
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F1", run_id), "ordenes_trabajo") if len(df) else 0
        # La marca de agua se actualiza en cargar_silver_ordenes(), cuando todo terminó bien.
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n, "marca_de_agua_usada": str(wm)}
    except Exception as e:
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "failed", error=str(e)[:500])
        raise


COLUMNAS_F2 = ["id_activo", "nombre", "tipo", "ubicacion_id", "fecha_instalacion", "criticidad"]


def extraer_activos(**contexto):
    """F2 · carga completa del catálogo (archivo CSV semanal, sin campo de control)."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    archivo = DATOS_DIR / "F2_activos" / "activos_catalogo.csv"
    try:
        df = pd.read_csv(archivo, dtype=str, keep_default_na=False)   # el crudo se guarda tal cual, como texto
        faltan = set(COLUMNAS_F2) - set(df.columns)
        if faltan:   # el Lab. 3 simula este cambio de esquema; aquí se detiene antes de borrar Bronze
            raise ValueError(f"Cambio de esquema en {archivo.name}: faltan columnas {sorted(faltan)}")
        with engine.begin() as cx:
            cx.execute(text("DROP TABLE IF EXISTS bronze.activos_catalogo"))   # carga completa: reemplazo total
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F2", run_id), "activos_catalogo")
        registrar_auditoria(run_id, "extraer_activos", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n}
    except Exception as e:
        registrar_auditoria(run_id, "extraer_activos", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def _get_con_reintentos(url, params, intentos=3, espera=5, timeout=10):
    """Reintenta ante errores 5xx o de conexión, con espera exponencial."""
    motivo = ""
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
            log.warning("API: intento %d fallido (%s); nuevo intento en %d s", k, motivo, espera * 2 ** (k - 1))
            time.sleep(espera * 2 ** (k - 1))
        else:
            log.warning("API: intento %d fallido (%s)", k, motivo)
    raise RuntimeError(f"La API no respondió después de {intentos} intentos ({motivo})")


def extraer_api(hasta=None, **contexto):
    """F3 · carga incremental desde la API: lecturas con ts > marca de agua y ts <= momento de la ejecución.

    Decisión (TODO del Lab. 1 sobre la marca de agua): se pide la ventana (marca de agua, ahora]. Así las lecturas
    con fecha futura (2027, sembradas en el lote) no entran ni empujan la marca de agua hacia adelante, lo que haría
    que las lecturas reales siguientes se perdieran. La nueva marca de agua (máximo ts cargado) se fija en
    cargar_silver_lecturas() solo si la carga a Silver termina bien."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    hasta = hasta or datetime.now()
    try:
        wm = leer_watermark("lecturas_api")
        registros, pagina = [], 1
        while True:
            resp = _get_con_reintentos(f"{API_URL}/lecturas",
                                       {"desde": wm.strftime("%Y-%m-%dT%H:%M:%S"),
                                        "hasta": hasta.strftime("%Y-%m-%dT%H:%M:%S"),
                                        "pagina": pagina, "limite": 10000})
            registros.extend(resp["datos"])
            if pagina >= resp["total_paginas"]:
                break
            pagina += 1
        df = pd.DataFrame(registros, columns=["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"])
        df = df.astype(object).where(df.notna(), None).astype(str)    # Bronze guarda el dato tal como llegó
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F3", run_id), "lecturas_api") if len(df) else 0
        registrar_auditoria(run_id, "extraer_api", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n, "ventana": f"({wm}, {hasta:%Y-%m-%d %H:%M:%S}]"}
    except Exception as e:
        registrar_auditoria(run_id, "extraer_api", inicio, "failed", error=str(e)[:500])
        raise


def extraer_geo(**contexto):
    """F4 y F5 · capas geoespaciales con GeoPandas; Bronze conserva el CRS original (F4 32617, F5 4326)."""
    import geopandas as gpd
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        est = gpd.read_file(DATOS_DIR / "F4_estaciones" / "estaciones.gpkg")
        sub = gpd.read_file(DATOS_DIR / "F5_subcuencas" / "subcuencas.shp")
        log.info("CRS F4: %s | CRS F5: %s", est.crs, sub.crs)
        est = gpd.GeoDataFrame(agregar_columnas_tecnicas(est, "F4", run_id), geometry="geometry", crs=est.crs)
        sub = gpd.GeoDataFrame(agregar_columnas_tecnicas(sub, "F5", run_id), geometry="geometry", crs=sub.crs)
        est.to_postgis("estaciones", engine, schema="bronze", if_exists="replace")   # capas de referencia: reemplazo
        sub.to_postgis("subcuencas", engine, schema="bronze", if_exists="replace")
        registrar_auditoria(run_id, "extraer_geo", inicio, "success", leidas=len(est) + len(sub),
                            escritas=len(est) + len(sub))
        return {"estaciones": len(est), "subcuencas": len(sub), "crs_f4": str(est.crs), "crs_f5": str(sub.crs)}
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
# Silver (pasos 4, 6 y 8)
# ---------------------------------------------------------------------------
# Estados: 10 formas de escribir 3 estados (perfilado, Actividad 1.3) -> ABIERTA, EN PROCESO, CERRADA
SQL_SILVER_ORDENES = """
WITH origen AS (
    SELECT DISTINCT ON (id_orden)
           id_orden, UPPER(TRIM(id_activo)) AS id_activo, fecha_apertura, fecha_cierre,
           CASE REPLACE(UPPER(TRIM(estado)), '_', ' ')
                WHEN 'CERRADA' THEN 'CERRADA' WHEN 'CERRADO' THEN 'CERRADA'
                WHEN 'ABIERTA' THEN 'ABIERTA' WHEN 'ABIERTO' THEN 'ABIERTA'
                WHEN 'EN PROCESO' THEN 'EN PROCESO'
                ELSE UPPER(TRIM(estado)) END AS estado,
           TRIM(tipo_mantenimiento) AS tipo_mantenimiento, costo, updated_at, _id_ejecucion
    FROM   bronze.ordenes_trabajo
    WHERE  _id_ejecucion = :run_id
    ORDER  BY id_orden, updated_at DESC
)
INSERT INTO silver.ordenes_trabajo AS s
       (id_orden, id_activo, fecha_apertura, fecha_cierre, estado, tipo_mantenimiento, costo, updated_at, _id_ejecucion)
SELECT id_orden, id_activo, fecha_apertura,
       CASE WHEN estado = 'CERRADA' THEN fecha_cierre END,          -- fecha_cierre nula si estado <> CERRADA
       estado, tipo_mantenimiento, costo, updated_at, _id_ejecucion
FROM   origen
ON CONFLICT (id_orden) DO UPDATE
   SET id_activo = EXCLUDED.id_activo, estado = EXCLUDED.estado, fecha_cierre = EXCLUDED.fecha_cierre,
       tipo_mantenimiento = EXCLUDED.tipo_mantenimiento, costo = EXCLUDED.costo,
       updated_at = EXCLUDED.updated_at, _id_ejecucion = EXCLUDED._id_ejecucion, _fecha_carga = now()
   WHERE (s.id_activo, s.estado, s.fecha_cierre, s.tipo_mantenimiento, s.costo, s.updated_at)
         IS DISTINCT FROM
         (EXCLUDED.id_activo, EXCLUDED.estado, EXCLUDED.fecha_cierre, EXCLUDED.tipo_mantenimiento,
          EXCLUDED.costo, EXCLUDED.updated_at)
RETURNING (xmax = 0) AS insertado;
"""


def cargar_silver_ordenes(run_id):
    """UPSERT por id_orden. Devuelve leídas (Bronze de esta ejecución), insertadas y actualizadas.
    Solo actualiza filas que cambiaron, así una repetición no reescribe nada."""
    inicio = datetime.now()
    try:
        with engine.begin() as cx:
            leidas = cx.execute(text("SELECT COUNT(*) FROM bronze.ordenes_trabajo WHERE _id_ejecucion = :r"),
                                {"r": run_id}).scalar() if _existe(cx, "bronze", "ordenes_trabajo") else 0
            filas = cx.execute(text(SQL_SILVER_ORDENES), {"run_id": run_id}).fetchall() if leidas else []
            insertadas = sum(1 for f in filas if f.insertado)
            actualizadas = len(filas) - insertadas
            nuevo_wm = cx.execute(text("SELECT MAX(updated_at) FROM bronze.ordenes_trabajo WHERE _id_ejecucion = :r"),
                                  {"r": run_id}).scalar() if leidas else None
            if nuevo_wm:
                actualizar_watermark("ordenes_trabajo", nuevo_wm, cx)   # misma transacción: todo o nada
        registrar_auditoria(run_id, "cargar_silver_ordenes", inicio, "success", leidas=leidas,
                            escritas=insertadas + actualizadas)
        return {"leidas": leidas, "insertadas": insertadas, "actualizadas": actualizadas,
                "marca_de_agua": str(nuevo_wm) if nuevo_wm else "sin cambios"}
    except Exception as e:
        registrar_auditoria(run_id, "cargar_silver_ordenes", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


# Catálogo de tipos de activo: 22 variantes en bruto -> 8 tipos estándar (Actividad 1.3)
TIPOS_ACTIVO = {
    "generador": "Generador", "generador electrico": "Generador",
    "valvula": "Válvula", "compuerta": "Compuerta", "pluviometro": "Pluviómetro",
    "tablero electrico": "Tablero eléctrico", "sensor de nivel": "Sensor de nivel", "sensor nivel": "Sensor de nivel",
    "tuberia": "Tubería", "bomba": "Bomba", "bomba centrifuga": "Bomba",
}


def _normalizar_clave(s):
    import unicodedata
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower()
    return re.sub(r"\s+", " ", s).strip()


def cargar_silver_activos(run_id):
    """F2 a Silver: reemplazo completo dentro de una transacción, solo si F2 se extrajo en esta ejecución."""
    inicio = datetime.now()
    try:
        with engine.begin() as cx:
            if not _existe(cx, "bronze", "activos_catalogo"):
                raise RuntimeError("bronze.activos_catalogo no existe")
            b = pd.read_sql(text("SELECT * FROM bronze.activos_catalogo WHERE _id_ejecucion = :r"), cx,
                            params={"r": run_id})
            if b.empty:   # F2 no se extrajo en esta ejecución (p. ej., archivo inexistente): Silver se conserva
                registrar_auditoria(run_id, "cargar_silver_activos", inicio, "skipped",
                                    error="Sin datos nuevos de F2 en esta ejecución; se conserva silver.activos")
                return {"leidas": 0, "escritas": 0, "estado": "omitido"}
            df = pd.DataFrame({
                "id_activo": b["id_activo"].str.strip().str.upper(),
                "nombre": b["nombre"].str.strip().str.replace(r"\s+", " ", regex=True).str.capitalize(),
                "tipo_activo": b["tipo"].map(lambda t: TIPOS_ACTIVO.get(_normalizar_clave(t), str(t).strip())),
                "ubicacion_id": b["ubicacion_id"].str.strip().str.upper(),
                "fecha_instalacion": _parse_ts(b["fecha_instalacion"]).dt.date,
                "criticidad": b["criticidad"].str.strip().str.capitalize(),
            })
            df = df.drop_duplicates(subset="id_activo", keep="first")       # 60 duplicados por clave
            df["_id_ejecucion"] = run_id
            cx.execute(text("DELETE FROM silver.activos"))
            df.to_sql("activos", cx, schema="silver", if_exists="append", index=False)
        registrar_auditoria(run_id, "cargar_silver_activos", inicio, "success", leidas=len(b), escritas=len(df),
                            rechazadas=len(b) - len(df))
        return {"leidas": len(b), "escritas": len(df), "duplicados_eliminados": len(b) - len(df)}
    except Exception as e:
        registrar_auditoria(run_id, "cargar_silver_activos", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def cargar_silver_lecturas(run_id):
    """F3 a Silver: tipos (coma decimal, fechas en dos formatos), deduplicación por (estacion_id, ts) y UPSERT.
    Las reglas de rango e integridad referencial se agregan en el Laboratorio No. 2 (validar_calidad)."""
    inicio = datetime.now()
    try:
        with engine.begin() as cx:
            if not _existe(cx, "bronze", "lecturas_api"):
                return {"leidas": 0, "escritas": 0}
            b = pd.read_sql(text("SELECT * FROM bronze.lecturas_api WHERE _id_ejecucion = :r"), cx,
                            params={"r": run_id})
            if b.empty:
                registrar_auditoria(run_id, "cargar_silver_lecturas", inicio, "success")
                return {"leidas": 0, "escritas": 0}
            df = pd.DataFrame({
                "estacion_id": b["estacion_id"].str.strip().str.upper(),
                "ts": _parse_ts(b["ts"]),
                "lluvia_mm": _a_numero(b["lluvia_mm"]),
                "nivel_m": _a_numero(b["nivel_m"]),
                "temp_c": _a_numero(b["temp_c"]),
            })
            fecha_invalida = df["ts"].isna()
            if fecha_invalida.any():
                log.warning("%d lecturas con fecha no interpretable se descartan: %s", fecha_invalida.sum(),
                            b.loc[fecha_invalida, "ts"].head(5).tolist())
            df = df[~fecha_invalida]
            n_antes = len(df)
            df = df.drop_duplicates(subset=["estacion_id", "ts"], keep="last")
            if df.empty:   # todo el lote se descartó: no hay nada que cargar ni marca de agua que mover
                registrar_auditoria(run_id, "cargar_silver_lecturas", inicio, "success", leidas=len(b),
                                    rechazadas=int(fecha_invalida.sum()))
                return {"leidas": len(b), "fecha_invalida": int(fecha_invalida.sum()), "insertadas": 0,
                        "actualizadas": 0, "marca_de_agua": "sin cambios"}
            df["_id_ejecucion"] = run_id
            cx.execute(text("CREATE TEMP TABLE tmp_lecturas (LIKE silver.lecturas INCLUDING DEFAULTS) ON COMMIT DROP"))
            registros = (df.astype(object).where(df.notna(), None)
                         .assign(ts=lambda d: d["ts"].map(lambda t: t.to_pydatetime() if t is not None else None))
                         .to_dict(orient="records"))
            cx.execute(text("INSERT INTO tmp_lecturas (estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion) "
                            "VALUES (:estacion_id, :ts, :lluvia_mm, :nivel_m, :temp_c, :_id_ejecucion)"), registros)
            res = cx.execute(text("""
                INSERT INTO silver.lecturas AS s (estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion)
                SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion FROM tmp_lecturas
                ON CONFLICT (estacion_id, ts) DO UPDATE
                   SET lluvia_mm = EXCLUDED.lluvia_mm, nivel_m = EXCLUDED.nivel_m, temp_c = EXCLUDED.temp_c,
                       _id_ejecucion = EXCLUDED._id_ejecucion, _fecha_carga = now()
                   WHERE (s.lluvia_mm, s.nivel_m, s.temp_c) IS DISTINCT FROM
                         (EXCLUDED.lluvia_mm, EXCLUDED.nivel_m, EXCLUDED.temp_c)
                RETURNING (xmax = 0) AS insertado""")).fetchall()
            nuevo_wm = df["ts"].max()
            if pd.notna(nuevo_wm):
                actualizar_watermark("lecturas_api", nuevo_wm.to_pydatetime(), cx)
        ins = sum(1 for f in res if f.insertado)
        resultado = {"leidas": len(b), "fecha_invalida": int(fecha_invalida.sum()),
                     "duplicados_eliminados": n_antes - len(df), "insertadas": ins, "actualizadas": len(res) - ins,
                     "marca_de_agua": str(nuevo_wm)}
        registrar_auditoria(run_id, "cargar_silver_lecturas", inicio, "success", leidas=len(b), escritas=len(res),
                            rechazadas=int(fecha_invalida.sum()))
        return resultado
    except Exception as e:
        registrar_auditoria(run_id, "cargar_silver_lecturas", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


SQL_SILVER_ESTACIONES = """
INSERT INTO silver.estaciones AS s (estacion_id, nombre, tipo, elevacion_m, activa, geom)
SELECT UPPER(TRIM(estacion_id)), TRIM(nombre), TRIM(tipo), elevacion_m::numeric(7,1),
       CASE WHEN activa::text IN ('1', 't', 'true', 'True', 'S', 'Si', 'Sí') THEN TRUE
            WHEN activa::text IN ('0', 'f', 'false', 'False', 'N', 'No') THEN FALSE END,
       ST_Transform(geometry, 32617)::geometry(Point, 32617)
FROM   bronze.estaciones
ON CONFLICT (estacion_id) DO UPDATE
   SET nombre = EXCLUDED.nombre, tipo = EXCLUDED.tipo, elevacion_m = EXCLUDED.elevacion_m,
       activa = EXCLUDED.activa, geom = EXCLUDED.geom;
"""

# Reproyección 4326 -> 32617. ST_MakeValid repara SC-07 (autointersección) para que la unión espacial no falle;
# el registro de geometrías inválidas y su cuarentena se formalizan en el Laboratorio No. 2.
SQL_SILVER_SUBCUENCAS = """
INSERT INTO silver.subcuencas AS s (id_subcuenca, nombre, cod_cuenca, area_km2, geom)
SELECT TRIM(id_subcuen), TRIM(nombre), TRIM(cod_cuenca),
       ROUND((ST_Area(g) / 1e6)::numeric, 2), g
FROM  (SELECT id_subcuen, nombre, cod_cuenca,
              ST_Multi(ST_CollectionExtract(ST_MakeValid(ST_Transform(geometry, 32617)), 3))::geometry(MultiPolygon, 32617) AS g
       FROM bronze.subcuencas) t
ON CONFLICT (id_subcuenca) DO UPDATE
   SET nombre = EXCLUDED.nombre, cod_cuenca = EXCLUDED.cod_cuenca, area_km2 = EXCLUDED.area_km2, geom = EXCLUDED.geom;
"""


def cargar_silver_geo(run_id):
    inicio = datetime.now()
    try:
        with engine.begin() as cx:
            ne = cx.execute(text(SQL_SILVER_ESTACIONES)).rowcount
            ns = cx.execute(text(SQL_SILVER_SUBCUENCAS)).rowcount
            invalidas = cx.execute(text("SELECT COUNT(*) FROM bronze.subcuencas WHERE NOT ST_IsValid(geometry)")).scalar()
        registrar_auditoria(run_id, "cargar_silver_geo", inicio, "success", leidas=ne + ns, escritas=ne + ns)
        return {"estaciones": ne, "subcuencas": ns, "subcuencas_reparadas": invalidas, "crs_silver": "EPSG:32617"}
    except Exception as e:
        registrar_auditoria(run_id, "cargar_silver_geo", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def cargar_silver(**contexto):
    """Compatibilidad con el DAG del curso: carga todas las entidades de Silver."""
    run_id = nuevo_run_id(contexto)
    return {f.__name__: f(run_id) for f in (cargar_silver_ordenes, cargar_silver_activos,
                                             cargar_silver_lecturas, cargar_silver_geo)}


def _existe(cx, esquema, tabla):
    return cx.execute(text("SELECT to_regclass(:t) IS NOT NULL"), {"t": f"{esquema}.{tabla}"}).scalar()


# ---------------------------------------------------------------------------
# Gold (pasos 5 y 6) · reemplazo por rango de fechas en una transacción: idempotente
# ---------------------------------------------------------------------------
SQL_GOLD_DISPONIBILIDAD = """
DELETE FROM gold.disponibilidad_activos_diaria WHERE fecha BETWEEN :desde AND :hasta;
INSERT INTO gold.disponibilidad_activos_diaria
       (fecha, id_activo, tipo_activo, id_subcuenca, ordenes_abiertas, ordenes_cerradas, horas_fuera_servicio, _id_ejecucion)
SELECT o.fecha_apertura::date, o.id_activo, a.tipo_activo, sc.id_subcuenca,
       COUNT(*) FILTER (WHERE o.estado <> 'CERRADA'),
       COUNT(*) FILTER (WHERE o.estado = 'CERRADA'),
       COALESCE(ROUND(SUM(EXTRACT(EPOCH FROM (o.fecha_cierre - o.fecha_apertura)) / 3600.0)
             FILTER (WHERE o.tipo_mantenimiento = 'Correctivo' AND o.fecha_cierre > o.fecha_apertura)::numeric, 2), 0),
       :run_id
FROM   silver.ordenes_trabajo o
JOIN   silver.activos a ON a.id_activo = o.id_activo
LEFT   JOIN silver.estaciones e ON e.estacion_id = a.ubicacion_id
LEFT   JOIN LATERAL (SELECT s.id_subcuenca FROM silver.subcuencas s
                     WHERE ST_Within(e.geom, s.geom) ORDER BY s.id_subcuenca LIMIT 1) sc ON TRUE   -- activo -> estación -> subcuenca
WHERE  o.fecha_apertura::date BETWEEN :desde AND :hasta
GROUP  BY o.fecha_apertura::date, o.id_activo, a.tipo_activo, sc.id_subcuenca;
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
    """Reemplazo por rango de fechas (DELETE + INSERT en una transacción): idempotente."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        conteos = {}
        with engine.begin() as cx:
            for nombre, sql in (("disponibilidad_activos_diaria", SQL_GOLD_DISPONIBILIDAD),
                                ("lluvia_subcuenca_diaria", SQL_GOLD_LLUVIA)):
                for sentencia in [s for s in sql.split(";") if s.strip()]:
                    r = cx.execute(text(sentencia), {"desde": desde, "hasta": hasta, "run_id": run_id})
                conteos[nombre] = r.rowcount
        registrar_auditoria(run_id, "construir_gold", inicio, "success", escritas=sum(conteos.values()))
        return conteos
    except Exception as e:
        registrar_auditoria(run_id, "construir_gold", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def reporte_calidad(**contexto):
    """TODO (Lab. 2): calcular los indicadores por dimensión y guardar el reporte (CSV o tabla)."""
    raise NotImplementedError("Complete reporte_calidad() en el Laboratorio No. 2")


def alerta_falla(contexto):
    """Callback de Airflow ante una falla definitiva. TODO (Lab. 3): enviar correo o mensaje de Teams."""
    ti = contexto.get("task_instance")
    print(f"ALERTA · DAG {contexto.get('dag').dag_id if contexto.get('dag') else ''} · "
          f"tarea {ti.task_id if ti else ''} falló · {contexto.get('exception')}")


# ---------------------------------------------------------------------------
# Orquestación manual (paso 7: try/except por fuente y continuación controlada)
# ---------------------------------------------------------------------------
def ejecutar_pipeline(run_id=None, desde="2026-10-01", hasta="2026-10-31"):
    """Ejecuta todo el flujo. Si una fuente falla, se registra el error y se continúa con las demás.
    Silver de una fuente se carga solo si su extracción terminó bien en esta ejecución."""
    run_id = run_id or nuevo_run_id()
    log.info("=== Inicio de ejecución %s ===", run_id)
    resumen, errores = {"run_id": run_id}, {}

    def paso(nombre, funcion, *args, **kwargs):
        try:
            resumen[nombre] = funcion(*args, **kwargs)
            return True
        except Exception as e:
            errores[nombre] = f"{type(e).__name__}: {e}"
            resumen[nombre] = "FALLÓ"
            log.error("Paso %s falló: %s · se continúa con el resto", nombre, errores[nombre])
            return False

    ok = {
        "F1": paso("extraer_ordenes", extraer_ordenes, run_id=run_id),
        "F2": paso("extraer_activos", extraer_activos, run_id=run_id),
        "F3": paso("extraer_api", extraer_api, run_id=run_id),
        "F4F5": paso("extraer_geo", extraer_geo, run_id=run_id),
    }
    if ok["F4F5"]:
        paso("silver_geo", cargar_silver_geo, run_id)
    paso("silver_activos", cargar_silver_activos, run_id)       # si F2 falló, conserva el Silver anterior
    if ok["F1"]:
        paso("silver_ordenes", cargar_silver_ordenes, run_id)
    if ok["F3"]:
        paso("silver_lecturas", cargar_silver_lecturas, run_id)
    if not any(k.startswith("silver_") and resumen.get(k) == "FALLÓ" for k in resumen):
        paso("gold", construir_gold, desde, hasta, run_id=run_id)
    else:
        resumen["gold"] = "OMITIDO (falló una carga a Silver)"
        log.warning("Gold no se reconstruye porque una carga a Silver falló")
    resumen["errores"] = errores
    log.info("=== Fin de ejecución %s · %d error(es) ===", run_id, len(errores))
    return resumen


if __name__ == "__main__":
    print(json.dumps(ejecutar_pipeline(), indent=2, ensure_ascii=False, default=str))
