"""
Laboratorio No. 3 · Evidencias desde la base de datos (cuaderno págs. 19-20; hojas L3 del libro del equipo):

  registro_ejecuciones.csv   una fila por ejecución del DAG: auditoría + estado final según Airflow (airflow_meta)
  auditoria_lab3.csv         etl_control.auditoria_ejecucion de las ejecuciones del Lab. 3 (una fila por tarea/intento)
  metricas_ejecucion.csv     métricas de observabilidad por ejecución con umbral y semáforo
  alertas.csv                alertas emitidas (falla de tarea, reintento, métrica fuera de umbral)
  linaje_traza.csv           traza real de una fila de gold.lluvia_subcuenca_diaria hasta la API (F3) y las capas F4/F5
  capturas/12..15_*.png      las mismas tablas como imagen

Uso (desde la raíz del repositorio):  python laboratorios/lab3_orquestacion/evidencias_lab3.py
"""
import os
import sys
from datetime import datetime
from pathlib import Path

import matplotlib
import pandas as pd
from sqlalchemy import create_engine, text

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "pipeline"))
sys.path.insert(0, str(RAIZ / "laboratorios" / "lab1_pipeline"))
import etl_hidrodatos as etl                   # noqa: E402
from capturas import dibujar_tabla              # noqa: E402  (mismo estilo que los labs 1 y 2)

AQUI = Path("\\\\?\\" + str(Path(__file__).resolve().parent))      # \\?\ : la ruta de OneDrive supera 260
EVID, CAPT = AQUI / "evidencias", AQUI / "evidencias" / "capturas"
MORADO = "#6f2c9f"
DESDE = "2026-12-24"            # el Lab. 3 empezó tras el reinicio del entorno de esta fecha
FECHA_LINAJE = "2026-10-20"     # día reprocesado con backfill (falla 3)


def q(sql, **p):
    with etl.engine.begin() as cx:
        return pd.read_sql(text(sql), cx, params=p)


def estados_airflow():
    """Estado final de cada ejecución según Airflow (base airflow_meta, misma instancia de PostgreSQL)."""
    url = os.environ["PG_URL"].rsplit("/", 1)[0] + "/airflow_meta"
    with create_engine(url).connect() as cx:
        return pd.read_sql(text("""SELECT run_id, run_type, state AS estado_airflow,
                                          execution_date AT TIME ZONE 'America/Panama' AS fecha_logica
                                   FROM dag_run WHERE dag_id = 'hidrodatos_diario'"""), cx)


def guardar_png(titulo, bloques, nombre, ancho=17):
    alto = 1.2 + sum(max(2, len(df) + 1.6) * 0.33 for _, df in bloques)
    fig, axes = plt.subplots(len(bloques), 1, figsize=(ancho, alto),
                             gridspec_kw={"height_ratios": [max(2, len(df) + 1.5) for _, df in bloques]})
    fig.text(0.01, 1 - 0.3 / alto, titulo, fontsize=14, fontweight="bold", color=MORADO, va="top")
    fig.text(0.01, 1 - 0.6 / alto, f"Caso HidroDatos · Curso 11 · Laboratorio No. 3 · consulta del "
                                   f"{datetime.now():%Y-%m-%d %H:%M}", fontsize=9, color="#555", va="top")
    for ax, (sub, df) in zip(axes if len(bloques) > 1 else [axes], bloques):
        dibujar_tabla(ax, df, sub, MORADO, tam=7.5)
    fig.tight_layout(rect=(0, 0, 1, 1 - 0.85 / alto))
    fig.savefig(CAPT / nombre, dpi=130)
    plt.close(fig)


def main():
    CAPT.mkdir(parents=True, exist_ok=True)

    # 1 · Registro de ejecuciones (cuaderno pág. 19 y hoja "L3 Ejecuciones")
    res = q("SELECT * FROM etl_control.v_resumen_ejecuciones WHERE inicio >= :d ORDER BY inicio", d=DESDE)
    reg = res.merge(estados_airflow(), on="run_id", how="left").reset_index(drop=True)
    reg.insert(0, "ejecucion", range(1, len(reg) + 1))
    reg.to_csv(EVID / "registro_ejecuciones.csv", index=False, encoding="utf-8")

    aud = q("SELECT * FROM etl_control.auditoria_ejecucion WHERE inicio >= :d ORDER BY id", d=DESDE)
    aud.to_csv(EVID / "auditoria_lab3.csv", index=False, encoding="utf-8")
    met = q("""SELECT m.* FROM etl_control.metricas_ejecucion m
               JOIN etl_control.v_resumen_ejecuciones r USING (run_id) WHERE r.inicio >= :d ORDER BY r.inicio, m.metrica""", d=DESDE)
    met.to_csv(EVID / "metricas_ejecucion.csv", index=False, encoding="utf-8")
    ale = q("SELECT * FROM etl_control.alertas WHERE fecha >= :d ORDER BY id", d=DESDE)
    ale.to_csv(EVID / "alertas.csv", index=False, encoding="utf-8")

    vista = reg.assign(inicio=reg["inicio"].dt.strftime("%Y-%m-%d %H:%M:%S"),
                       run_id=reg["run_id"].str.slice(0, 46))[
        ["ejecucion", "run_id", "inicio", "duracion_min", "leidas", "escritas_silver", "rechazadas",
         "intentos_fallidos", "tareas_con_falla", "estado_airflow"]].astype(object).fillna("-")
    muestra_aud = aud[aud["run_id"].isin(reg["run_id"].iloc[[0, 4, 6]])].assign(
        inicio=lambda d: d["inicio"].dt.strftime("%H:%M:%S"), fin=lambda d: d["fin"].dt.strftime("%H:%M:%S"),
        run_id=lambda d: d["run_id"].str.slice(0, 40), mensaje_error=lambda d: d["mensaje_error"].str.slice(0, 70))[
        ["run_id", "dag_id", "task_id", "inicio", "fin", "filas_leidas", "filas_escritas", "filas_rechazadas", "estado",
         "mensaje_error"]].fillna("-")
    guardar_png("Registro de ejecuciones y tabla de auditoría · etl_control.auditoria_ejecucion",
                [("Una fila por ejecución del DAG (vista etl_control.v_resumen_ejecuciones + estado en Airflow)", vista),
                 ("Auditoría por tarea · corrida 1 (exitosa), falla 2 (esquema CSV) y falla 3 (lote retenido)", muestra_aud)],
                "12_registro_ejecuciones_auditoria.png")

    ult = met.merge(reg[["run_id", "ejecucion"]], on="run_id")
    ult = ult.assign(valor=ult["valor"].astype(object).where(ult["valor"].notna(), "-"),
                     detalle=ult["detalle"].str.slice(0, 85))[["ejecucion", "metrica", "valor", "unidad", "umbral", "estado", "detalle"]]
    guardar_png("Métricas de observabilidad por ejecución · etl_control.metricas_ejecucion", [
        ("Volumen, frescura, duración, tasa de rechazo y errores de tarea, con umbral y semáforo", ult)],
        "13_metricas_ejecucion.png", ancho=18)
    va = ale.assign(fecha=ale["fecha"].dt.strftime("%H:%M:%S"), run_id=ale["run_id"].str.slice(0, 40),
                    mensaje=ale["mensaje"].str.slice(0, 95))[["fecha", "run_id", "task_id", "tipo", "severidad",
                                                              "destinatario", "canales", "mensaje"]]
    guardar_png("Alertas emitidas · etl_control.alertas (y pipeline/logs/alertas.log)", [
        ("Falla definitiva de tarea (on_failure_callback), reintento (on_retry_callback) y métricas fuera de umbral", va)],
        "14_alertas.png", ancho=19)

    # 2 · Traza de linaje de una fila Gold (día reprocesado), de Gold hacia la fuente
    g = q("""SELECT fecha, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones, _id_ejecucion
             FROM gold.lluvia_subcuenca_diaria WHERE fecha = :f ORDER BY lluvia_acumulada_mm DESC LIMIT 1""",
          f=FECHA_LINAJE).iloc[0]
    est = q("""SELECT e.estacion_id FROM silver.estaciones e JOIN silver.subcuencas s ON ST_Within(e.geom, s.geom)
               WHERE s.id_subcuenca = :s ORDER BY 1""", s=g["id_subcuenca"])["estacion_id"].tolist()
    sil = q("""SELECT _id_ejecucion, COUNT(*) AS filas, ROUND(SUM(lluvia_mm)::numeric, 1) AS lluvia_total
               FROM silver.lecturas WHERE ts::date = :f AND estacion_id = ANY(:e) GROUP BY 1""", f=FECHA_LINAJE, e=est)
    brz = q("""SELECT _id_ejecucion, _fuente, COUNT(*) AS filas FROM bronze.lecturas_api
               WHERE LEFT(ts, 10) = :f AND estacion_id = ANY(:e) GROUP BY 1, 2 ORDER BY 1""", f=FECHA_LINAJE, e=est)
    cua = q("""SELECT _id_ejecucion, regla, COUNT(*) AS filas FROM quarantine.lecturas_rechazadas
               WHERE registro_original->>'estacion_id' = ANY(:e) AND LEFT(registro_original->>'ts', 10) = :f
               GROUP BY 1, 2 ORDER BY 1, 2""", f=FECHA_LINAJE, e=est)
    geo = q("""SELECT 'bronze.estaciones' AS tabla, _id_ejecucion, _fuente FROM bronze.estaciones LIMIT 1""")
    filas = [("GOLD", "gold.lluvia_subcuenca_diaria",
              f"{g['fecha']} · {g['id_subcuenca']} {g['nombre']}: {g['lluvia_acumulada_mm']} mm (promedio de "
              f"{g['n_estaciones']} estaciones), nivel máx. {g['nivel_max_m']} m", 1, g["_id_ejecucion"], "construir_gold"),
             ("SILVER", "silver.estaciones + silver.subcuencas (EPSG:32617)",
              f"Unión espacial ST_Within: estaciones de la subcuenca = {', '.join(est)}", len(est), "-", "cargar_silver")]
    for _, r in sil.iterrows():
        filas.append(("SILVER", "silver.lecturas (UPSERT por estacion_id, ts)",
                      f"Lecturas válidas del {FECHA_LINAJE} de esas estaciones · suma {r['lluvia_total']} mm", int(r["filas"]),
                      r["_id_ejecucion"], "validar_calidad -> cargar_silver"))
    for _, r in cua.iterrows():
        filas.append(("CUARENTENA", "quarantine.lecturas_rechazadas", f"Regla {r['regla']} (no llegan a Silver)",
                      int(r["filas"]), r["_id_ejecucion"], "validar_calidad"))
    for _, r in brz.iterrows():
        filas.append(("BRONZE", "bronze.lecturas_api (dato crudo + _hash_registro)",
                      f"Lecturas crudas del {FECHA_LINAJE} de esas estaciones (_fuente {r['_fuente']})", int(r["filas"]),
                      r["_id_ejecucion"], "extraer_api"))
    filas.append(("BRONZE", "bronze.estaciones / bronze.subcuencas", "Capas F4 (EPSG:32617) y F5 (EPSG:4326) tal como llegan",
                  "-", geo["_id_ejecucion"].iloc[0], "extraer_geo"))
    filas += [("FUENTE", "F3 · API GET /lecturas?desde=&hasta=", "API de telemetría (api_lecturas_mock.py), paginada",
               "-", "-", "extraer_api"),
              ("FUENTE", "F4 estaciones.gpkg · F5 subcuencas.shp", "Archivos geoespaciales (GeoPandas)", "-", "-", "extraer_geo")]
    lin = pd.DataFrame(filas, columns=["capa", "objeto", "detalle", "filas", "_id_ejecucion", "tarea"])
    lin.to_csv(EVID / "linaje_traza.csv", index=False, encoding="utf-8")
    guardar_png(f"Linaje operativo de gold.lluvia_subcuenca_diaria · traza de una fila ({FECHA_LINAJE}, {g['id_subcuenca']})", [
        ("De Gold a la fuente por _id_ejecucion, claves naturales y unión espacial (las columnas técnicas de Bronze "
         "y Silver permiten la traza)", lin.assign(_id_ejecucion=lin["_id_ejecucion"].astype(str).str.slice(0, 42)))],
        "15_linaje_traza_gold.png", ancho=19)

    print(vista.to_string(index=False))
    print(lin.to_string(index=False))


if __name__ == "__main__":
    main()
