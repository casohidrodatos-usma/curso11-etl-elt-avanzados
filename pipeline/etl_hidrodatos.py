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

Laboratorio No. 2 (págs. 14-16): validar_calidad() con Pandera + cuarentena y reporte_calidad() con la decisión del lote.
Laboratorio No. 3 (págs. 18-21), para correr como tareas del DAG dags/hidrodatos_diario.py:
    - parámetros por ejecución (conf: fecha de reproceso, archivo de activos) y reproceso por backfill
    - errores no recuperables (cambio de esquema, lote retenido) que fallan sin reintentar
    - reintentos idempotentes (Bronze borra el mismo _id_ejecucion antes de insertar; watermark monotónico)
    - emitir_alerta(), alerta_falla(), aviso_reintento() y monitorear_ejecucion() -> etl_control.alertas y
      etl_control.metricas_ejecucion (sql/lab3_observabilidad.sql)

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


# Lab. 3 · Errores que no se arreglan reintentando (en Airflow: la tarea falla sin gastar los 3 reintentos)
try:
    from airflow.exceptions import AirflowFailException as _BaseNoRecuperable
except ImportError:      # fuera de Airflow (ejecución manual en Windows)
    _BaseNoRecuperable = Exception


class ErrorNoRecuperable(_BaseNoRecuperable):
    """Cambio de esquema u otro error de datos: requiere intervención, no un reintento."""


class LoteRetenido(ErrorNoRecuperable):
    """El lote no cumple el criterio de aceptación del contrato: no pasa a Silver ni a Gold."""


def parametros(contexto):
    """Parámetros de la ejecución en Airflow (params del DAG, que incluyen el conf del trigger)."""
    return dict(contexto.get("params") or {}) if contexto else {}


def fecha_reproceso(contexto):
    """Fecha que se reprocesa: params['fecha'] (trigger con conf) o, en un backfill, la fecha lógica.
    None = ejecución normal (incremental por marca de agua)."""
    if not contexto:
        return None
    f = parametros(contexto).get("fecha")
    if f:
        return pd.Timestamp(f).date()
    if str(contexto.get("run_id", "")).startswith("backfill__") and contexto.get("logical_date"):
        return pd.Timestamp(contexto["logical_date"]).tz_convert("America/Panama").date()
    return None


def leer_watermark(fuente):
    with engine.begin() as cx:
        return cx.execute(text("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente = :f"),
                          {"f": fuente}).scalar()


def actualizar_watermark(fuente, valor, cx=None):
    """Llamar SOLO cuando la carga terminó con éxito. Si se pasa cx, se hace en la misma transacción.
    Lab. 3: la marca de agua solo avanza (GREATEST). Reprocesar una fecha antigua no la hace retroceder."""
    sql = text("UPDATE etl_control.watermark SET ultimo_valor = GREATEST(ultimo_valor, :v), actualizado_en = now() "
               "WHERE fuente = :f")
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


def cargar_bronze(df, tabla, run_id=None):
    """Bronze conserva el dato crudo: se agrega (append), nunca se transforma.
    Lab. 3: si se da run_id, primero borra lo que esa misma ejecución haya cargado antes, para que un reintento
    de Airflow (misma ejecución) no duplique el lote."""
    if run_id:
        with engine.begin() as cx:
            if _existe(cx, "bronze", tabla):
                cx.execute(text(f"DELETE FROM bronze.{tabla} WHERE _id_ejecucion = :r"), {"r": run_id})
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
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F1", run_id), "ordenes_trabajo", run_id) if len(df) else 0
        # La marca de agua se actualiza en cargar_silver_ordenes(), cuando todo terminó bien.
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n, "marca_de_agua_usada": str(wm)}
    except Exception as e:
        registrar_auditoria(run_id, "extraer_ordenes", inicio, "failed", error=str(e)[:500])
        raise


COLUMNAS_F2 = ["id_activo", "nombre", "tipo", "ubicacion_id", "fecha_instalacion", "criticidad"]


def extraer_activos(**contexto):
    """F2 · carga completa del catálogo (archivo CSV semanal, sin campo de control).
    Lab. 3: el archivo se puede cambiar con el parámetro 'archivo_activos' del DAG (simulación de la falla 2 con
    activos_catalogo_v2_esquema_cambiado.csv, sin tocar el material del curso)."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    archivo = DATOS_DIR / "F2_activos" / (parametros(contexto).get("archivo_activos") or "activos_catalogo.csv")
    try:
        df = pd.read_csv(archivo, dtype=str, keep_default_na=False)   # el crudo se guarda tal cual, como texto
        faltan = set(COLUMNAS_F2) - set(df.columns)
        if faltan:   # el Lab. 3 simula este cambio de esquema; aquí se detiene antes de borrar Bronze
            raise ErrorNoRecuperable(f"Cambio de esquema en {archivo.name}: faltan columnas {sorted(faltan)}; "
                                     f"columnas recibidas {list(df.columns)}")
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
    fecha = fecha_reproceso(contexto)
    try:
        if fecha:   # Lab. 3 · reproceso de una fecha: ventana [fecha 00:00, fecha + 1 día), sin usar la marca de agua
            wm = datetime.combine(fecha, datetime.min.time()) - pd.Timedelta(seconds=1)
            hasta = datetime.combine(fecha, datetime.min.time()) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        else:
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
        esperadas = ["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]
        if registros and set(esperadas) - set(registros[0]):   # Lab. 3 · cambio de esquema en la API
            raise ErrorNoRecuperable(f"Cambio de esquema en la API: faltan {sorted(set(esperadas) - set(registros[0]))};"
                                     f" campos recibidos {sorted(registros[0])}")
        df = pd.DataFrame(registros, columns=esperadas)
        df = df.astype(object).where(df.notna(), None).astype(str)    # Bronze guarda el dato tal como llegó
        n = cargar_bronze(agregar_columnas_tecnicas(df, "F3", run_id), "lecturas_api", run_id) if len(df) else 0
        registrar_auditoria(run_id, "extraer_api", inicio, "success", leidas=len(df), escritas=n)
        return {"filas": n, "ventana": f"({wm}, {hasta:%Y-%m-%d %H:%M:%S}]", "reproceso": str(fecha) if fecha else None}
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
def asegurar_objetos_calidad():
    """Crea (si no existen) las tablas de calidad del Lab. 2 (sql/lab2_calidad.sql) y las de observabilidad
    del Lab. 3 (sql/lab3_observabilidad.sql)."""
    for script in ("lab2_calidad.sql", "lab3_observabilidad.sql"):
        sql = (AQUI / "sql" / script).read_text(encoding="utf-8")
        with engine.begin() as cx:
            with cx.connection.cursor() as cur:     # cursor directo sin parámetros: el '%' del script no se interpreta
                cur.execute(sql)


def enviar_a_cuarentena(rechazados, regla, motivo, run_id, tabla="quarantine.lecturas_rechazadas"):
    """Inserta el registro original (JSON), la regla incumplida, el motivo, _id_ejecucion y la fecha.
    regla y motivo pueden ser un valor para todo el lote o el nombre de una columna de 'rechazados'."""
    if rechazados is None or rechazados.empty:
        return 0
    datos = rechazados.drop(columns=[c for c in rechazados.columns if c.startswith("_")], errors="ignore")
    datos = datos.astype(object).where(datos.notna(), None)      # vacíos como null (NaN no es JSON válido)
    filas = [{"reg": json.dumps(r, ensure_ascii=False, default=str),
              "regla": rechazados[regla].iloc[i] if regla in rechazados.columns else regla,
              "motivo": rechazados[motivo].iloc[i] if motivo in rechazados.columns else motivo, "run": run_id}
             for i, r in enumerate(datos.to_dict(orient="records"))]
    with engine.begin() as cx:
        cx.execute(text(f"INSERT INTO {tabla} (registro_original, regla, motivo, _id_ejecucion) "
                        "VALUES (CAST(:reg AS jsonb), :regla, :motivo, :run)"), filas)
    return len(filas)


def _guardar_metricas(cx, run_id, metricas):
    for dim, m in metricas.items():
        cx.execute(text("""INSERT INTO etl_control.metricas_calidad (run_id, dimension, reglas, total, validos, nota)
                           VALUES (:r, :d, :reglas, :t, :v, :n)
                           ON CONFLICT (run_id, dimension) DO UPDATE
                           SET reglas = EXCLUDED.reglas, total = EXCLUDED.total, validos = EXCLUDED.validos,
                               nota = EXCLUDED.nota"""),
                   {"r": run_id, "d": dim, "reglas": m.get("reglas"), "t": m["total"], "v": m["validos"],
                    "n": m.get("nota")})


def validar_calidad(**contexto):
    """Lab. 2 · Aplica las reglas de validaciones_calidad.py (Pandera, lazy) a las lecturas de Bronze de la ejecución.
    Críticas -> quarantine.lecturas_rechazadas; advertencias -> quarantine.lecturas_advertencias (el registro sigue).
    Los válidos quedan en silver.stg_lecturas_validas para cargar_silver_lecturas().
    Lab. 3 (en el DAG corre antes de cargar_silver):
      * el catálogo de estaciones es silver.estaciones más bronze.estaciones de esta ejecución (extraer_geo ya
        terminó), para que tras un reinicio del entorno las lecturas no se rechacen por integridad referencial;
      * criterio de aceptación del contrato (Act. 2.2): si menos del 98 % del lote es válido, el lote se retiene
        (LoteRetenido): cuarentena y métricas quedan registradas, pero no pasa a Silver ni a Gold."""
    import validaciones_calidad as vc
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        asegurar_objetos_calidad()
        with engine.begin() as cx:
            b = pd.read_sql(text("SELECT * FROM bronze.lecturas_api WHERE _id_ejecucion = :r"), cx, params={"r": run_id}) \
                if _existe(cx, "bronze", "lecturas_api") else pd.DataFrame()
            estaciones = set(cx.execute(text("SELECT estacion_id FROM silver.estaciones")).scalars())
            if _existe(cx, "bronze", "estaciones"):
                estaciones |= {str(e).strip().upper() for e in cx.execute(text(
                    "SELECT estacion_id FROM bronze.estaciones WHERE _id_ejecucion = :r"), {"r": run_id}).scalars()}
        if b.empty:
            registrar_auditoria(run_id, "validar_calidad", inicio, "success")
            return {"leidas": 0}
        validos, rechazados, advertencias, conteo = vc.validar(b, estaciones)
        with engine.begin() as cx:   # reintento de la misma ejecución: no duplicar la cuarentena
            for t in ("quarantine.lecturas_rechazadas", "quarantine.lecturas_advertencias"):
                cx.execute(text(f"DELETE FROM {t} WHERE _id_ejecucion = :r"), {"r": run_id})
        n_rech = enviar_a_cuarentena(rechazados, "_regla", "_motivo", run_id)
        n_adv = enviar_a_cuarentena(advertencias, "_regla", "_motivo", run_id, "quarantine.lecturas_advertencias")
        metricas = vc.metricas_por_dimension(len(b), rechazados, advertencias)
        with engine.begin() as cx:
            cx.execute(text("DELETE FROM silver.stg_lecturas_validas WHERE _id_ejecucion = :r"), {"r": run_id})
            registros = (validos.astype(object).where(validos.notna(), None)
                         .assign(ts=lambda d: d["ts"].map(lambda t: t.to_pydatetime()), _id_ejecucion=run_id)
                         .to_dict(orient="records"))
            if registros:
                cx.execute(text("INSERT INTO silver.stg_lecturas_validas (estacion_id, ts, lluvia_mm, nivel_m, temp_c, "
                                "_id_ejecucion) VALUES (:estacion_id, :ts, :lluvia_mm, :nivel_m, :temp_c, :_id_ejecucion)"),
                           registros)
            _guardar_metricas(cx, run_id, metricas)
        pct_validos = round(100 * len(validos) / len(b), 2)
        if pct_validos < CRITERIO_VALIDOS:
            with engine.begin() as cx:   # el lote retenido no queda disponible para Silver
                cx.execute(text("DELETE FROM silver.stg_lecturas_validas WHERE _id_ejecucion = :r"), {"r": run_id})
            motivo = (f"Lote retenido: {pct_validos} % de registros válidos (< {CRITERIO_VALIDOS} % del contrato); "
                      f"{n_rech} en cuarentena; fallas por regla: {({r: n for r, n in conteo.items() if n})}")
            registrar_auditoria(run_id, "validar_calidad", inicio, "failed", leidas=len(b), escritas=0,
                                rechazadas=n_rech, error=motivo[:500])
            raise LoteRetenido(motivo)
        registrar_auditoria(run_id, "validar_calidad", inicio, "success", leidas=len(b), escritas=len(validos),
                            rechazadas=n_rech)
        return {"leidas": len(b), "validos": len(validos), "rechazados": n_rech, "advertencias": n_adv,
                "pct_validos": pct_validos, "fallas_por_regla": {r: n for r, n in conteo.items() if n}}
    except LoteRetenido:
        raise
    except Exception as e:
        registrar_auditoria(run_id, "validar_calidad", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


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
    """F3 a Silver con UPSERT por (estacion_id, ts).
    Lab. 2: si la ejecución pasó por validar_calidad(), se cargan solo los registros válidos
    (silver.stg_lecturas_validas); los rechazados ya están en cuarentena.
    Sin validación (comportamiento del Lab. 1): se tipifica desde Bronze aceptando coma decimal y dd/mm/aaaa."""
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
            validado = _existe(cx, "etl_control", "metricas_calidad") and cx.execute(
                text("SELECT COUNT(*) FROM etl_control.metricas_calidad WHERE run_id = :r"), {"r": run_id}).scalar() > 0
            if validado:
                df = pd.read_sql(text("SELECT estacion_id, ts, lluvia_mm::float, nivel_m::float, temp_c::float "
                                      "FROM silver.stg_lecturas_validas WHERE _id_ejecucion = :r"), cx,
                                 params={"r": run_id})
                df["ts"] = pd.to_datetime(df["ts"])
            else:
                df = pd.DataFrame({
                    "estacion_id": b["estacion_id"].str.strip().str.upper(),
                    "ts": _parse_ts(b["ts"]),
                    "lluvia_mm": _a_numero(b["lluvia_mm"]),
                    "nivel_m": _a_numero(b["nivel_m"]),
                    "temp_c": _a_numero(b["temp_c"]),
                })
            # La marca de agua avanza sobre todo lo recibido (también lo que fue a cuarentena), para no volver a pedirlo
            ts_recibidos = _parse_ts(b["ts"])
            wm_recibido = ts_recibidos[ts_recibidos <= pd.Timestamp.now()].max()
            fecha_invalida = df["ts"].isna()
            if fecha_invalida.any():
                log.warning("%d lecturas con fecha no interpretable se descartan: %s", fecha_invalida.sum(),
                            b.loc[fecha_invalida, "ts"].head(5).tolist())
            df = df[~fecha_invalida]
            n_antes = len(df)
            df = df.drop_duplicates(subset=["estacion_id", "ts"], keep="last")
            if df.empty:   # todo el lote se descartó: no hay nada que cargar
                if validado and pd.notna(wm_recibido):
                    actualizar_watermark("lecturas_api", wm_recibido.to_pydatetime(), cx)
                registrar_auditoria(run_id, "cargar_silver_lecturas", inicio, "success", leidas=len(b),
                                    rechazadas=int(fecha_invalida.sum()))
                return {"leidas": len(b), "fecha_invalida": int(fecha_invalida.sum()), "insertadas": 0,
                        "actualizadas": 0, "marca_de_agua": str(wm_recibido) if validado else "sin cambios"}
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
            nuevo_wm = wm_recibido if validado else df["ts"].max()
            if pd.notna(nuevo_wm):
                actualizar_watermark("lecturas_api", nuevo_wm.to_pydatetime(), cx)
        ins = sum(1 for f in res if f.insertado)
        resultado = {"leidas": len(b), "origen": "validadas (Lab. 2)" if validado else "Bronze (Lab. 1)",
                     "cargadas_desde_validacion": len(df) if validado else None,
                     "fecha_invalida": int(fecha_invalida.sum()),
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
       CASE WHEN geometry IS NULL OR ST_IsEmpty(geometry) OR (ST_X(geometry) = 0 AND ST_Y(geometry) = 0)
            THEN NULL                                              -- R11: coordenadas nulas o (0,0) -> sin geometría
            ELSE ST_Transform(geometry, 32617)::geometry(Point, 32617) END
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


SQL_SOLAPES = """
SELECT a.id_subcuenca AS a, b.id_subcuenca AS b, ST_Area(ST_Intersection(a.geom, b.geom)) / 1e6 AS km2
FROM   silver.subcuencas a JOIN silver.subcuencas b
       ON a.id_subcuenca < b.id_subcuenca AND ST_Intersects(a.geom, b.geom)
WHERE  ST_Area(ST_Intersection(a.geom, b.geom)) > 1          -- más de 1 m2 (tolerancia numérica)
"""

# Corrección de solapamientos: a la subcuenca reparada se le recorta lo que se superpone con sus vecinas
SQL_RECORTAR_SOLAPES = """
UPDATE silver.subcuencas s
SET    geom = ST_Multi(ST_CollectionExtract(ST_Difference(s.geom, o.u), 3))::geometry(MultiPolygon, 32617),
       area_km2 = ROUND((ST_Area(ST_Difference(s.geom, o.u)) / 1e6)::numeric, 2)
FROM  (SELECT s2.id_subcuenca, ST_Union(v.geom) AS u
       FROM   silver.subcuencas s2 JOIN silver.subcuencas v
              ON v.id_subcuenca <> s2.id_subcuenca AND ST_Intersects(s2.geom, v.geom)
       WHERE  s2.id_subcuenca = ANY(:ids)
       GROUP  BY s2.id_subcuenca) o
WHERE  s.id_subcuenca = o.id_subcuenca
"""


def cargar_silver_geo(run_id):
    """F4 y F5 a Silver con validación geoespacial (Lab. 2, paso 5):
       validez (ST_MakeValid), CRS esperado (EPSG:32617), coordenadas nulas o en (0,0), estaciones dentro de la
       cuenca y solapamientos entre subcuencas. Lo detectado se registra en quarantine.geometrias_rechazadas."""
    inicio = datetime.now()
    try:
        with engine.begin() as cx:
            calidad = _existe(cx, "quarantine", "geometrias_rechazadas")
            # --- Diagnóstico sobre Bronze (antes de corregir)
            f5_invalidas = cx.execute(text("SELECT id_subcuen, ST_IsValidReason(geometry) FROM bronze.subcuencas "
                                           "WHERE NOT ST_IsValid(geometry)")).all()
            srid_f4 = sorted(set(cx.execute(text("SELECT ST_SRID(geometry) FROM bronze.estaciones")).scalars()))
            srid_f5 = sorted(set(cx.execute(text("SELECT ST_SRID(geometry) FROM bronze.subcuencas")).scalars()))
            f4_cero = cx.execute(text("SELECT estacion_id FROM bronze.estaciones WHERE geometry IS NULL OR "
                                      "ST_IsEmpty(geometry) OR (ST_X(geometry) = 0 AND ST_Y(geometry) = 0)")).scalars().all()
            # --- Carga a Silver (reproyección + ST_MakeValid; (0,0) queda sin geometría)
            ne = cx.execute(text(SQL_SILVER_ESTACIONES)).rowcount
            ns = cx.execute(text(SQL_SILVER_SUBCUENCAS)).rowcount
            # --- Solapamientos: diagnóstico, recorte de la(s) subcuenca(s) reparada(s) y verificación
            solapes_antes = cx.execute(text(SQL_SOLAPES)).all()
            reparadas = [r[0] for r in f5_invalidas]
            if reparadas and solapes_antes:
                cx.execute(text(SQL_RECORTAR_SOLAPES), {"ids": reparadas})
            solapes_despues = cx.execute(text(SQL_SOLAPES)).all()
            aun_invalidas = cx.execute(text("SELECT COUNT(*) FROM silver.subcuencas WHERE NOT ST_IsValid(geom)")).scalar()
            fuera = cx.execute(text("""SELECT e.estacion_id FROM silver.estaciones e
                                       WHERE e.geom IS NOT NULL AND NOT EXISTS
                                             (SELECT 1 FROM silver.subcuencas s WHERE ST_Within(e.geom, s.geom))
                                       ORDER BY 1""")).scalars().all()
            if calidad:
                filas = []
                for sid, motivo in f5_invalidas:
                    filas.append(("F5", sid, "R02", "Crítica", motivo,
                                  "ST_MakeValid: corregida" + (" (sigue inválida: cuarentena)" if aun_invalidas else "")))
                for a, b, km2 in solapes_antes:
                    filas.append(("F5", a, "R02", "Crítica", f"Solapamiento de {km2:.2f} km² con {b}",
                                  f"Se recorta la subcuenca reparada; solapamientos restantes: {len(solapes_despues)}"))
                for est in f4_cero:
                    filas.append(("F4", est, "R11", "Crítica", "Coordenadas nulas o en (0,0)",
                                  "Sin geometría en Silver (no entra en la unión espacial); solicitar coordenadas al productor"))
                for est in fuera:
                    filas.append(("F4", est, "R12", "Advertencia", "La estación queda fuera de todas las subcuencas",
                                  "Pasa a Silver y se registra; no aporta a ninguna subcuenca; verificar coordenadas"))
                if any(s != 32617 for s in srid_f5 + srid_f4):
                    filas.append(("F5", "todas", "R02", "Crítica", f"CRS de origen F4={srid_f4} F5={srid_f5}",
                                  "Reproyectadas a EPSG:32617 con ST_Transform"))
                for capa, obj, regla_, sev, motivo, accion in filas:
                    tabla_b = "bronze.estaciones" if capa == "F4" else "bronze.subcuencas"
                    col_id = "estacion_id" if capa == "F4" else "id_subcuen"
                    cx.execute(text(f"""INSERT INTO quarantine.geometrias_rechazadas
                                        (capa, id_objeto, regla, severidad, motivo, accion, geometria_original, _id_ejecucion)
                                        VALUES (:c, :o, :r, :s, :m, :a,
                                                (SELECT geometry FROM {tabla_b} WHERE {col_id} = :o LIMIT 1), :run)"""),
                               {"c": capa, "o": obj, "r": regla_, "s": sev, "m": motivo, "a": accion, "run": run_id})
                total = ne + ns
                validos = total - len(f4_cero) - aun_invalidas - len(solapes_despues)
                _guardar_metricas(cx, run_id, {"Validez geoespacial": {
                    "total": total, "validos": validos, "reglas": "R02, R11, R12",
                    "nota": (f"Antes de corregir: {total - len(f4_cero) - len(f5_invalidas)}/{total} válidas "
                             f"({', '.join(reparadas) or 'ninguna'} inválida; {', '.join(f4_cero) or 'ninguna'} en (0,0)). "
                             f"Fuera de la cuenca (advertencia): {', '.join(fuera) or 'ninguna'}")}})
        res = {"estaciones": ne, "subcuencas": ns, "crs_origen": {"F4": srid_f4, "F5": srid_f5}, "crs_silver": 32617,
               "f5_invalidas": [r[0] for r in f5_invalidas], "f5_aun_invalidas": aun_invalidas,
               "f4_sin_coordenadas": f4_cero, "f4_fuera_de_cuenca": fuera,
               "solapes_antes": [(a, b, round(k, 2)) for a, b, k in solapes_antes], "solapes_despues": len(solapes_despues)}
        registrar_auditoria(run_id, "cargar_silver_geo", inicio, "success", leidas=ne + ns, escritas=ne + ns,
                            rechazadas=len(f4_cero))
        return res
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
    """Reemplazo por rango de fechas (DELETE + INSERT en una transacción): idempotente.
    Lab. 3 · en el DAG se llama con desde=None: el rango sale de la ejecución:
      * reproceso (params 'fecha' o backfill): solo esa fecha;
      * ejecución normal: de la primera a la última fecha que esta ejecución escribió en Silver (lecturas y órdenes);
        si no escribió nada (re-ejecución sin datos nuevos), Gold no se toca."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        if desde is None:
            fecha = fecha_reproceso(contexto)
            if fecha:
                desde = hasta = str(fecha)
            else:
                with engine.begin() as cx:
                    desde, hasta = cx.execute(text("""
                        SELECT MIN(f), MAX(f) FROM (
                            SELECT ts::date AS f FROM silver.lecturas WHERE _id_ejecucion = :r
                            UNION ALL
                            SELECT fecha_apertura::date FROM silver.ordenes_trabajo WHERE _id_ejecucion = :r) t"""),
                        {"r": run_id}).one()
                if desde is None:
                    registrar_auditoria(run_id, "construir_gold", inicio, "success")
                    return {"rango": None, "motivo": "La ejecución no escribió datos nuevos en Silver"}
                desde, hasta = str(desde), str(hasta)
        conteos = {"rango": f"{desde} a {hasta}"}
        with engine.begin() as cx:
            for nombre, sql in (("disponibilidad_activos_diaria", SQL_GOLD_DISPONIBILIDAD),
                                ("lluvia_subcuenca_diaria", SQL_GOLD_LLUVIA)):
                for sentencia in [s for s in sql.split(";") if s.strip()]:
                    r = cx.execute(text(sentencia), {"desde": desde, "hasta": hasta, "run_id": run_id})
                conteos[nombre] = r.rowcount
        registrar_auditoria(run_id, "construir_gold", inicio, "success",
                            escritas=sum(v for v in conteos.values() if isinstance(v, int)))
        return conteos
    except Exception as e:
        registrar_auditoria(run_id, "construir_gold", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def reprocesar_cuarentena(corregir, reglas=None, run_id=None):
    """Reprocesa registros de quarantine.lecturas_rechazadas una vez corregidos (diapositiva 9: sin afectar los
    registros válidos). corregir(df) recibe los registros originales y devuelve la versión corregida (p. ej., el
    reenvío del productor). Los corregidos se vuelven a validar con las MISMAS reglas: los que pasan se cargan a
    silver.lecturas con UPSERT y se marcan reprocesado = TRUE; los que no, siguen en cuarentena."""
    import validaciones_calidad as vc
    run_id, inicio = run_id or f"reproceso__{datetime.now():%Y%m%dT%H%M%S}", datetime.now()
    try:
        with engine.begin() as cx:
            q = pd.read_sql(text("SELECT id, regla, registro_original FROM quarantine.lecturas_rechazadas "
                                 "WHERE NOT reprocesado" + (" AND regla = ANY(:reglas)" if reglas else "")),
                            cx, params={"reglas": list(reglas)} if reglas else {})
            estaciones = set(cx.execute(text("SELECT estacion_id FROM silver.estaciones")).scalars())
            existentes = pd.read_sql(text("SELECT estacion_id, ts FROM silver.lecturas"), cx)
        if q.empty:
            return {"candidatos": 0, "reprocesados": 0}
        originales = pd.json_normalize(q["registro_original"]).astype("string")
        corregidos = corregir(originales.copy())
        validos, rechazados, _, _ = vc.validar(corregidos, estaciones)
        # La regla de unicidad también se cumple frente a lo que ya está en Silver: no se pisa un registro válido
        llave = validos["estacion_id"] + "|" + validos["ts"].astype(str)
        ya_en_silver = llave.isin(existentes["estacion_id"] + "|" + pd.to_datetime(existentes["ts"]).astype(str))
        validos = validos[~ya_en_silver]
        ids_ok = q["id"].iloc[validos.index].tolist()
        with engine.begin() as cx:
            if len(validos):
                registros = (validos.astype(object).where(validos.notna(), None)
                             .assign(ts=lambda d: d["ts"].map(lambda t: t.to_pydatetime()), _id_ejecucion=run_id)
                             .to_dict(orient="records"))
                cx.execute(text("INSERT INTO silver.lecturas (estacion_id, ts, lluvia_mm, nivel_m, temp_c, _id_ejecucion) "
                                "VALUES (:estacion_id, :ts, :lluvia_mm, :nivel_m, :temp_c, :_id_ejecucion) "
                                "ON CONFLICT (estacion_id, ts) DO NOTHING"), registros)
                cx.execute(text("UPDATE quarantine.lecturas_rechazadas SET reprocesado = TRUE WHERE id = ANY(:ids)"),
                           {"ids": ids_ok})
        res = {"candidatos": len(q), "reprocesados": len(ids_ok), "siguen_en_cuarentena": len(q) - len(ids_ok),
               "ya_estaban_en_silver": int(ya_en_silver.sum()), "run_id": run_id}
        registrar_auditoria(run_id, "reprocesar_cuarentena", inicio, "success", leidas=len(q), escritas=len(ids_ok),
                            rechazadas=len(rechazados))
        return res
    except Exception as e:
        registrar_auditoria(run_id, "reprocesar_cuarentena", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


def corregir_formatos(df):
    """Corrección de formato acordada con el productor: ts dd/mm/aaaa h:mm -> ISO 8601 y coma decimal -> punto."""
    dmy = pd.to_datetime(df["ts"], format="%d/%m/%Y %H:%M", errors="coerce")
    df["ts"] = dmy.dt.strftime("%Y-%m-%dT%H:%M:%S").where(dmy.notna(), df["ts"])
    df["lluvia_mm"] = df["lluvia_mm"].str.replace(",", ".", regex=False)
    return df


# Umbrales del contrato de datos (Actividad 2.2) = diapositiva 5 de la Sesión 2
UMBRALES = {"Completitud": 98, "Unicidad": 100, "Validez de rangos": 99, "Validez de formato": 99,
            "Integridad referencial": 100, "Validez geoespacial": 100}
UMBRAL_OPORTUNIDAD_H = 2
VOLUMEN_DIARIO = (3500, 4200)
CRITERIO_VALIDOS = 98


def _semaforo(valor, umbral):
    """Verde si cumple; Amarillo hasta 2 puntos por debajo; Rojo en otro caso (mismo cálculo que la plantilla)."""
    return "Verde" if valor >= umbral else ("Amarillo" if valor >= umbral - 2 else "Rojo")


def reporte_calidad(**contexto):
    """Lab. 2 · Indicadores por dimensión vs. umbrales del contrato, semáforo y decisión sobre el lote.
    Guarda el reporte en etl_control.reporte_calidad y en pipeline/salidas/reporte_calidad_<run_id>.csv."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    try:
        with engine.begin() as cx:
            m = pd.read_sql(text("SELECT * FROM etl_control.metricas_calidad WHERE run_id = :r"), cx, params={"r": run_id})
            if m.empty:
                registrar_auditoria(run_id, "reporte_calidad", inicio, "skipped", error="Sin métricas para la ejecución")
                return {"decision": None}
            ini = cx.execute(text("SELECT MIN(inicio) FROM etl_control.auditoria_ejecucion WHERE run_id = :r"),
                             {"r": run_id}).scalar() or inicio
            lote = cx.execute(text("""SELECT COUNT(*) AS n, COUNT(DISTINCT ts::date) AS dias, MAX(ts) AS ultimo
                                      FROM silver.stg_lecturas_validas WHERE _id_ejecucion = :r"""), {"r": run_id}).one()
            recibidas = cx.execute(text("SELECT COUNT(*) FROM bronze.lecturas_api WHERE _id_ejecucion = :r"),
                                   {"r": run_id}).scalar()
        filas = []
        for _, r in m.iterrows():
            pct = round(100 * r["validos"] / r["total"], 2) if r["total"] else 100.0
            umbral = UMBRALES.get(r["dimension"], 100)
            filas.append({"dimension": r["dimension"], "reglas": r["reglas"], "total": int(r["total"]),
                          "validos": int(r["validos"]), "valor": pct, "umbral": f">= {umbral} %",
                          "estado": _semaforo(pct, umbral), "nota": r["nota"]})
        # Oportunidad: lote histórico reprocesado -> se mide el tiempo desde el inicio de la corrida hasta el reporte
        horas = round((datetime.now() - ini).total_seconds() / 3600, 2)
        filas.append({"dimension": "Oportunidad (frescura)", "reglas": "SLA del contrato", "total": None,
                      "validos": None, "valor": horas, "umbral": f"< {UMBRAL_OPORTUNIDAD_H} h",
                      "estado": "Verde" if horas < UMBRAL_OPORTUNIDAD_H else
                                ("Amarillo" if horas < UMBRAL_OPORTUNIDAD_H + 1 else "Rojo"),
                      "nota": (f"Horas desde el inicio de la corrida hasta el reporte. Lote histórico (último dato "
                               f"{lote.ultimo}); en la corrida diaria de las 05:00 se publica antes de las 06:00")})
        rep = pd.DataFrame(filas)
        pct_validos = round(100 * lote.n / recibidas, 2) if recibidas else 0
        vol_dia = round(recibidas / lote.dias) if lote.dias else 0
        criterio_ok = pct_validos >= CRITERIO_VALIDOS and VOLUMEN_DIARIO[0] <= vol_dia <= VOLUMEN_DIARIO[1]
        rojos, amarillos = (rep["estado"] == "Rojo").sum(), (rep["estado"] == "Amarillo").sum()
        if not recibidas:   # Lab. 3 · re-ejecución sin lecturas nuevas: no hay lote que publicar ni retener
            decision = "Sin lecturas nuevas (nada que publicar)"
        elif rojos or not criterio_ok:
            decision = "Retener el lote"
        elif amarillos:
            decision = "Publicar con advertencia"
        else:
            decision = "Publicar en Gold"
        rep["decision"] = decision
        with engine.begin() as cx:
            cx.execute(text("DELETE FROM etl_control.reporte_calidad WHERE run_id = :r"), {"r": run_id})
            for f in rep.drop(columns="nota").astype(object).where(rep.drop(columns="nota").notna(), None).to_dict(orient="records"):
                cx.execute(text("""INSERT INTO etl_control.reporte_calidad
                                   (run_id, dimension, reglas, total, validos, valor, umbral, estado, decision)
                                   VALUES (:r, :dimension, :reglas, :total, :validos, :valor, :umbral, :estado, :decision)"""),
                           dict(f, r=run_id))
        (AQUI / "salidas").mkdir(exist_ok=True)
        rep.assign(run_id=run_id).to_csv(AQUI / "salidas" / f"reporte_calidad_{run_id}.csv", index=False, encoding="utf-8")
        resumen = {"decision": decision, "rojos": int(rojos), "amarillos": int(amarillos),
                   "pct_registros_validos": pct_validos, "volumen_promedio_diario": vol_dia, "criterio_contrato": criterio_ok,
                   "dimensiones": {f["dimension"]: f"{f['valor']} ({f['estado']})" for f in filas}}
        registrar_auditoria(run_id, "reporte_calidad", inicio, "success", leidas=recibidas, escritas=len(rep))
        log.info("Reporte de calidad %s: %s", run_id, decision)
        return resumen
    except Exception as e:
        registrar_auditoria(run_id, "reporte_calidad", inicio, "failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


# ---------------------------------------------------------------------------
# Laboratorio No. 3 · alertas y monitoreo
# ---------------------------------------------------------------------------
def emitir_alerta(run_id, task_id, tipo, severidad, mensaje, dag_id="hidrodatos_diario"):
    """Envía una alerta al responsable por todos los canales disponibles y la deja registrada.
    Siempre: etl_control.alertas y pipeline/logs/alertas.log. Opcionales (variables en pipeline/.env):
      TEAMS_WEBHOOK_URL                 -> mensaje al canal de Teams del equipo (Incoming Webhook / Workflows)
      SMTP_HOST, SMTP_PUERTO, SMTP_USUARIO, SMTP_CLAVE, ALERTA_CORREO -> correo al responsable
    El destinatario se toma de ALERTA_DESTINATARIO (por defecto, el responsable del pipeline)."""
    destinatario = os.environ.get("ALERTA_DESTINATARIO", "Responsable del pipeline (owner: equipo_datos)")
    texto = f"[{severidad.upper()}] {dag_id} · {task_id or '-'} · {run_id}: {mensaje}"
    canales = ["tabla", "log"]
    with open(AQUI / "logs" / "alertas.log", "a", encoding="utf-8") as f:
        f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} · para: {destinatario} · {texto}\n")
    log.warning("ALERTA %s", texto)
    if os.environ.get("TEAMS_WEBHOOK_URL"):
        try:
            requests.post(os.environ["TEAMS_WEBHOOK_URL"], json={"text": texto}, timeout=10).raise_for_status()
            canales.append("teams")
        except Exception as e:
            log.error("No se pudo enviar la alerta a Teams (%s)", type(e).__name__)
    if os.environ.get("SMTP_HOST") and os.environ.get("ALERTA_CORREO"):
        try:
            import smtplib
            from email.message import EmailMessage
            m = EmailMessage()
            m["Subject"], m["From"], m["To"] = f"Alerta {dag_id}: {task_id}", os.environ.get(
                "SMTP_USUARIO", "airflow@localhost"), os.environ["ALERTA_CORREO"]
            m.set_content(texto)
            with smtplib.SMTP(os.environ["SMTP_HOST"], int(os.environ.get("SMTP_PUERTO", 587)), timeout=15) as smtp:
                smtp.starttls()
                if os.environ.get("SMTP_USUARIO"):
                    smtp.login(os.environ["SMTP_USUARIO"], os.environ.get("SMTP_CLAVE", ""))
                smtp.send_message(m)
            canales.append("correo")
        except Exception as e:
            log.error("No se pudo enviar la alerta por correo (%s)", type(e).__name__)
    try:
        with engine.begin() as cx:
            cx.execute(text("""INSERT INTO etl_control.alertas
                               (run_id, dag_id, task_id, tipo, severidad, mensaje, destinatario, canales)
                               VALUES (:r, :d, :t, :tipo, :s, :m, :dest, :c)"""),
                       {"r": run_id, "d": dag_id, "t": task_id, "tipo": tipo, "s": severidad, "m": mensaje[:2000],
                        "dest": destinatario, "c": ", ".join(canales)})
    except Exception as e:
        log.error("No se pudo registrar la alerta en la base (%s); queda en logs/alertas.log", type(e).__name__)
    return canales


def alerta_falla(contexto):
    """Callback de Airflow (on_failure_callback): falla definitiva de una tarea, después de agotar los reintentos
    o por un error no recuperable. Avisa al responsable con la tarea, el intento, el error y el enlace al log."""
    ti = contexto.get("task_instance")
    dag = contexto.get("dag")
    exc = contexto.get("exception")
    intentos = getattr(ti, "try_number", None)
    mensaje = (f"Falla definitiva tras {intentos} intento(s): {type(exc).__name__ if exc else ''}: {exc}. "
               f"Las tareas posteriores no se ejecutan. Log: {getattr(ti, 'log_url', '')}")
    emitir_alerta(contexto.get("run_id"), getattr(ti, "task_id", None), "falla_tarea", "critica", mensaje,
                  dag.dag_id if dag else "hidrodatos_diario")


def aviso_reintento(contexto):
    """Callback de Airflow (on_retry_callback): la tarea falló y se reintentará; aviso temprano al responsable."""
    ti = contexto.get("task_instance")
    exc = contexto.get("exception")
    emitir_alerta(contexto.get("run_id"), getattr(ti, "task_id", None), "reintento", "advertencia",
                  f"Intento {getattr(ti, 'try_number', '?')} fallido ({type(exc).__name__ if exc else ''}: {exc}); "
                  f"Airflow reintentará con espera exponencial (base 5 min, tope 20 min; máx. 3 reintentos).")


# Umbrales de observabilidad (cuaderno pág. 20, hoja "L3 Métricas")
UMBRAL_DURACION_MIN = 50       # ruta crítica de los tiempos máximos de la Actividad 3.1
SLA_FRESCURA_MIN = 60          # corrida de las 05:00 -> datos del día antes de las 06:00
UMBRAL_RECHAZO_PCT = 100 - CRITERIO_VALIDOS   # 2 %: criterio de aceptación del contrato (Act. 2.2)


def _ultimo(aud, task_id, columna):
    filas = aud[aud["task_id"] == task_id].sort_values("id")
    return filas.iloc[-1][columna] if len(filas) else None


def monitorear_ejecucion(**contexto):
    """Lab. 3 · Última tarea del DAG (trigger_rule all_done): calcula las métricas de observabilidad de la
    ejecución, las guarda en etl_control.metricas_ejecucion y alerta las que están fuera de umbral.
    Si alguna tarea falló, termina en falla para que la ejecución del DAG quede marcada como fallida."""
    run_id, inicio = nuevo_run_id(contexto), datetime.now()
    asegurar_objetos_calidad()
    dr = contexto.get("dag_run")
    with engine.begin() as cx:
        aud = pd.read_sql(text("SELECT * FROM etl_control.auditoria_ejecucion WHERE run_id = :r"), cx,
                          params={"r": run_id})
        # días del lote: solo fechas ISO (las de formato dd/mm/aaaa son errores de formato del mismo día)
        dias = cx.execute(text("SELECT COUNT(DISTINCT LEFT(ts, 10)) FROM bronze.lecturas_api "
                               "WHERE _id_ejecucion = :r AND ts ~ '^\\d{4}-\\d{2}-\\d{2}'"),
                          {"r": run_id}).scalar() if _existe(cx, "bronze", "lecturas_api") else 0
        gold_max = cx.execute(text("SELECT MAX(fecha) FROM gold.lluvia_subcuenca_diaria")).scalar()
    # Estados de las tareas según Airflow (fallas definitivas y reintentos)
    tis = [ti for ti in (dr.get_task_instances() if dr else []) if ti.task_id != "monitorear_ejecucion"]
    fallidas = sorted(ti.task_id for ti in tis if ti.state == "failed")
    omitidas = sorted(ti.task_id for ti in tis if ti.state == "upstream_failed")
    reintentos = sum(max((ti.try_number or 1) - 1, 0) for ti in tis)

    ahora = pd.Timestamp.now(tz="America/Panama")
    # Inicio real: la primera tarea registrada en la auditoría (un 'tasks clear' reinicia el start_date del DAG run)
    if len(aud):
        arranque = pd.Timestamp(aud["inicio"].min()).tz_localize("America/Panama")
    else:
        arranque = pd.Timestamp(dr.start_date).tz_convert("America/Panama") if dr and dr.start_date else ahora
    # Hora en que la ejecución debía correr: programada -> fin del intervalo (05:00 del día); manual -> su fecha
    # lógica (con -e se puede fijar una hora pasada: falla 4); reproceso de una fecha -> no aplica (a demanda)
    tipo = getattr(getattr(dr, "run_type", None), "value", getattr(dr, "run_type", "")) or ""
    if fecha_reproceso(contexto):
        programada = arranque
    elif tipo == "scheduled" and contexto.get("data_interval_end"):
        programada = pd.Timestamp(contexto["data_interval_end"]).tz_convert("America/Panama")
    elif contexto.get("logical_date"):
        programada = pd.Timestamp(contexto["logical_date"]).tz_convert("America/Panama")
    else:
        programada = arranque
    m = []

    leidas = _ultimo(aud, "extraer_api", "filas_leidas") if "extraer_api" not in fallidas else None
    if leidas is None:
        m.append(("Volumen", None, "lecturas/día", f"{VOLUMEN_DIARIO[0]}-{VOLUMEN_DIARIO[1]} lecturas/día", "Rojo",
                  "extraer_api no terminó: no hay lote de lecturas"))
    elif leidas == 0:
        m.append(("Volumen", 0, "lecturas/día", f"{VOLUMEN_DIARIO[0]}-{VOLUMEN_DIARIO[1]} lecturas/día", "Amarillo",
                  "La API no entregó lecturas nuevas (normal solo si es una re-ejecución del mismo día)"))
    else:
        por_dia = round(leidas / max(dias, 1))
        m.append(("Volumen", por_dia, "lecturas/día", f"{VOLUMEN_DIARIO[0]}-{VOLUMEN_DIARIO[1]} lecturas/día",
                  "Verde" if VOLUMEN_DIARIO[0] <= por_dia <= VOLUMEN_DIARIO[1] else "Rojo",
                  f"{leidas} lecturas en {dias} día(s)"))

    # Horas reales según la auditoría (no la hora del monitoreo, que puede volver a ejecutarse más tarde)
    def _hora(serie):
        return pd.Timestamp(serie.max()).tz_localize("America/Panama") if len(serie.dropna()) else ahora
    fin_gold = _hora(aud.loc[(aud["task_id"] == "construir_gold") & (aud["estado"] == "success"), "fin"])
    fin_tareas = _hora(aud.loc[aud["task_id"] != "monitorear_ejecucion", "fin"])
    publicado = "construir_gold" not in fallidas + omitidas
    retraso = round(((fin_gold if publicado else ahora) - programada).total_seconds() / 60, 1)
    m.append(("Frescura", retraso, "min desde la hora programada", f"<= {SLA_FRESCURA_MIN} min (05:00 -> 06:00)",
              "Verde" if publicado and retraso <= SLA_FRESCURA_MIN else "Rojo",
              (f"Gold publicado a las {fin_gold:%H:%M} (programada {programada:%Y-%m-%d %H:%M}); " if publicado else
               "Gold NO se publicó en esta ejecución; ") + f"último día en gold.lluvia_subcuenca_diaria: {gold_max}"))

    duracion = round((fin_tareas - arranque).total_seconds() / 60, 1)
    m.append(("Duración", duracion, "min", f"<= {UMBRAL_DURACION_MIN} min (ruta crítica Act. 3.1)",
              "Verde" if duracion <= UMBRAL_DURACION_MIN else ("Amarillo" if duracion <= SLA_FRESCURA_MIN else "Rojo"),
              f"Desde el inicio de la ejecución ({arranque:%H:%M:%S}) hasta el fin de la última tarea ({fin_tareas:%H:%M:%S})"))

    l_val, r_val = _ultimo(aud, "validar_calidad", "filas_leidas"), _ultimo(aud, "validar_calidad", "filas_rechazadas")
    if l_val:
        tasa = round(100 * r_val / l_val, 2)
        m.append(("Tasa de rechazo", tasa, "%", f"<= {UMBRAL_RECHAZO_PCT} %", "Verde" if tasa <= UMBRAL_RECHAZO_PCT else "Rojo",
                  f"{r_val} de {l_val} lecturas a cuarentena"))
    else:
        m.append(("Tasa de rechazo", None, "%", f"<= {UMBRAL_RECHAZO_PCT} %", "Verde" if leidas == 0 else "Rojo",
                  "Sin lote validado en esta ejecución"))

    m.append(("Errores de tarea", len(fallidas), "tareas fallidas", "0 fallas definitivas",
              "Rojo" if fallidas else ("Amarillo" if reintentos else "Verde"),
              f"Fallidas: {fallidas or '-'}; no ejecutadas (upstream_failed): {omitidas or '-'}; reintentos: {reintentos}"))

    with engine.begin() as cx:   # idempotente: si el monitoreo se repite, reemplaza sus alertas de métricas
        cx.execute(text("DELETE FROM etl_control.alertas WHERE run_id = :r AND tipo = 'metrica'"), {"r": run_id})
        for metrica, valor, unidad, umbral, estado, detalle in m:
            cx.execute(text("""INSERT INTO etl_control.metricas_ejecucion (run_id, metrica, valor, unidad, umbral, estado, detalle)
                               VALUES (:r, :m, :v, :u, :um, :e, :d)
                               ON CONFLICT (run_id, metrica) DO UPDATE SET valor = EXCLUDED.valor, unidad = EXCLUDED.unidad,
                                      umbral = EXCLUDED.umbral, estado = EXCLUDED.estado, detalle = EXCLUDED.detalle,
                                      fecha = now()"""),
                       {"r": run_id, "m": metrica, "v": valor, "u": unidad, "um": umbral, "e": estado, "d": detalle})
    for metrica, valor, unidad, umbral, estado, detalle in m:
        if estado != "Verde":
            emitir_alerta(run_id, "monitorear_ejecucion", "metrica", "critica" if estado == "Rojo" else "advertencia",
                          f"{metrica} = {valor} {unidad} (umbral {umbral}). {detalle}")
    resumen = {metrica: f"{valor} {unidad} ({estado})" for metrica, valor, unidad, _, estado, _ in m}
    registrar_auditoria(run_id, "monitorear_ejecucion", inicio, "success", escritas=len(m))
    if fallidas:
        raise ErrorNoRecuperable(f"La ejecución tuvo tareas fallidas {fallidas}; métricas: {resumen}")
    return resumen


# ---------------------------------------------------------------------------
# Orquestación manual (paso 7: try/except por fuente y continuación controlada)
# ---------------------------------------------------------------------------
def ejecutar_pipeline(run_id=None, desde="2026-10-01", hasta="2026-10-31", validar=True):
    """Ejecuta todo el flujo. Si una fuente falla, se registra el error y se continúa con las demás.
    Silver de una fuente se carga solo si su extracción terminó bien en esta ejecución.
    Lab. 2 (validar=True): las lecturas se validan entre Bronze y Silver, se genera el reporte de calidad y
    Gold solo se publica si la decisión no es 'Retener el lote'."""
    run_id = run_id or nuevo_run_id()
    log.info("=== Inicio de ejecución %s ===", run_id)
    resumen, errores = {"run_id": run_id}, {}
    if validar:
        try:
            asegurar_objetos_calidad()
        except Exception as e:
            log.error("No se pudieron crear los objetos de calidad (%s); se ejecuta sin validación", e)
            validar = False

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
        if not validar or paso("validar_calidad", validar_calidad, run_id=run_id):
            paso("silver_lecturas", cargar_silver_lecturas, run_id)
    decision = None
    if validar and (ok["F3"] or ok["F4F5"]):
        paso("reporte_calidad", reporte_calidad, run_id=run_id)
        decision = resumen["reporte_calidad"].get("decision") if isinstance(resumen.get("reporte_calidad"), dict) else None
    if any(k.startswith(("silver_", "validar_")) and resumen.get(k) == "FALLÓ" for k in resumen):
        resumen["gold"] = "OMITIDO (falló una carga a Silver)"
    elif decision == "Retener el lote":
        resumen["gold"] = "OMITIDO (lote retenido por el reporte de calidad)"
        log.warning("Gold no se publica: el reporte de calidad decidió retener el lote")
    else:
        paso("gold", construir_gold, desde, hasta, run_id=run_id)
    if resumen.get("gold") == "OMITIDO (falló una carga a Silver)":
        log.warning("Gold no se reconstruye porque una carga a Silver falló")
    resumen["errores"] = errores
    log.info("=== Fin de ejecución %s · %d error(es) ===", run_id, len(errores))
    return resumen


if __name__ == "__main__":
    print(json.dumps(ejecutar_pipeline(), indent=2, ensure_ascii=False, default=str))
