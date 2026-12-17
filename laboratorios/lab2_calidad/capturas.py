"""
Laboratorio No. 2 · Capturas de evidencia (diapositiva 11): tabla de cuarentena con registros, reporte de calidad
con semáforo y mapa de las validaciones geoespaciales. Ejecutar después de ejecutar_lab2.py.

Uso (desde la raíz del repositorio):  python laboratorios/lab2_calidad/capturas.py
"""
import sys
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import matplotlib
import pandas as pd
from sqlalchemy import text

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "pipeline"))
sys.path.insert(0, str(RAIZ / "laboratorios" / "lab1_pipeline"))
import etl_hidrodatos as etl                   # noqa: E402
from capturas import dibujar_tabla, q          # noqa: E402  (mismo estilo que las capturas del Lab. 1)

SALIDA = Path(__file__).resolve().parent / "evidencias" / "capturas"
MORADO = "#6f2c9f"
COLOR_ESTADO = {"Verde": "#c8e6c9", "Amarillo": "#fff3b0", "Rojo": "#ffcdd2"}


def encabezado(fig, titulo, alto):
    fig.text(0.01, 1 - 0.32 / alto, titulo, fontsize=14, fontweight="bold", color=MORADO, va="top")
    fig.text(0.01, 1 - 0.62 / alto, f"Caso HidroDatos · Curso 11 · Laboratorio No. 2 · consulta del {datetime.now():%Y-%m-%d %H:%M}",
             fontsize=9, color="#555", va="top")


def main():
    SALIDA.mkdir(parents=True, exist_ok=True)
    run = q("SELECT run_id FROM etl_control.reporte_calidad ORDER BY fecha DESC LIMIT 1")["run_id"].iloc[0]

    # 1 · Cuarentena con registros
    resumen = q(f"SELECT regla, registros FROM quarantine.resumen_rechazos WHERE _id_ejecucion = '{run}' ORDER BY 2 DESC")
    muestra = q(f"""SELECT DISTINCT ON (regla) id, regla, left(motivo, 55) AS motivo,
                           registro_original->>'estacion_id' AS estacion_id, registro_original->>'ts' AS ts,
                           registro_original->>'lluvia_mm' AS lluvia_mm, registro_original->>'temp_c' AS temp_c,
                           left(_id_ejecucion, 31) AS _id_ejecucion, fecha::text AS fecha, reprocesado
                    FROM quarantine.lecturas_rechazadas WHERE _id_ejecucion = '{run}' ORDER BY regla, id""")
    muestra["fecha"] = muestra["fecha"].str[:19]
    geo = q(f"""SELECT capa, id_objeto, regla, severidad, left(motivo, 45) AS motivo, left(accion, 60) AS accion
                FROM quarantine.geometrias_rechazadas WHERE _id_ejecucion = '{run}' ORDER BY regla, id_objeto""")
    alto = 10
    fig, axes = plt.subplots(3, 1, figsize=(16, alto), gridspec_kw={"height_ratios": [len(resumen) + 1.5, len(muestra) + 1.5,
                                                                                     len(geo) + 1.5]})
    encabezado(fig, "Zona de cuarentena · quarantine.lecturas_rechazadas y quarantine.geometrias_rechazadas", alto)
    dibujar_tabla(axes[0], resumen, f"quarantine.resumen_rechazos · ejecución {run}", MORADO)
    dibujar_tabla(axes[1], muestra, "quarantine.lecturas_rechazadas · un registro por regla (registro original, regla, motivo, "
                                    "_id_ejecucion y fecha)", MORADO, tam=7.5)
    dibujar_tabla(axes[2], geo, "quarantine.geometrias_rechazadas · validaciones geoespaciales de F4 y F5", MORADO, tam=7.5)
    fig.tight_layout(rect=(0, 0, 1, 1 - 0.85 / alto))
    fig.savefig(SALIDA / "1_cuarentena.png", dpi=130)
    plt.close(fig)

    # 2 · Reporte de calidad con semáforo
    rep = q(f"""SELECT dimension, reglas, total::int AS total, validos::int AS validos, valor, umbral, estado, decision
                FROM etl_control.reporte_calidad WHERE run_id = '{run}'""")
    orden = ["Completitud", "Unicidad", "Validez de rangos", "Validez de formato", "Integridad referencial",
             "Validez geoespacial", "Oportunidad (frescura)"]
    rep = rep.set_index("dimension").loc[orden].reset_index()
    decision = rep["decision"].iloc[0]
    tabla = rep.drop(columns="decision").fillna("—")
    tabla["valor"] = [f"{v:.2f} %" if d != "Oportunidad (frescura)" else f"{v:.2f} h" for d, v in zip(rep["dimension"], rep["valor"])]
    fig, ax = plt.subplots(figsize=(13, 5))
    encabezado(fig, "Reporte de calidad del lote · etl_control.reporte_calidad", 5)
    dibujar_tabla(ax, tabla, f"Ejecución {run} · decisión: {decision.upper()}", MORADO, tam=9)
    for (fila, col), celda in ax.tables[0].get_celld().items():
        if fila > 0 and col == list(tabla.columns).index("estado"):
            celda.set_facecolor(COLOR_ESTADO.get(tabla["estado"].iloc[fila - 1], "white"))
    fig.tight_layout(rect=(0, 0, 1, 0.84))
    fig.savefig(SALIDA / "2_reporte_calidad.png", dpi=130)
    plt.close(fig)

    # 3 · Mapa de validaciones geoespaciales (Bronze vs. Silver)
    bronze = gpd.read_postgis(text("SELECT id_subcuen, ST_Transform(geometry, 32617) AS geom FROM bronze.subcuencas"),
                              etl.engine, geom_col="geom")
    silver = gpd.read_postgis(text("SELECT id_subcuenca, geom FROM silver.subcuencas"), etl.engine, geom_col="geom")
    est = gpd.read_postgis(text("""SELECT e.estacion_id, e.geom, EXISTS (SELECT 1 FROM silver.subcuencas s
                                   WHERE ST_Within(e.geom, s.geom)) AS dentro FROM silver.estaciones e WHERE e.geom IS NOT NULL"""),
                           etl.engine, geom_col="geom")
    fig, axes = plt.subplots(1, 2, figsize=(15, 6.5), sharex=True, sharey=True)
    for ax, (titulo, capa, col) in zip(axes, [("Bronze: SC-07 inválida (autointersección) y solapada", bronze, "id_subcuen"),
                                              ("Silver: SC-07 reparada (ST_MakeValid) y recortada", silver, "id_subcuenca")]):
        capa.plot(ax=ax, facecolor="#e8eef7", edgecolor="#555", linewidth=0.7)
        capa[capa[col] == "SC-07"].plot(ax=ax, facecolor="#f6c28b", edgecolor="#c0392b", linewidth=1.2, alpha=0.85)
        for _, r in capa.iterrows():
            p = r.geom.representative_point()
            ax.annotate(r[col], (p.x, p.y), ha="center", fontsize=7)
        est[est.dentro].plot(ax=ax, color="#a8860c", markersize=10)
        est[~est.dentro].plot(ax=ax, color="#c62828", marker="X", markersize=50)
        for _, r in est[~est.dentro].iterrows():
            ax.annotate(f"{r.estacion_id} (fuera)", (r.geom.x, r.geom.y), xytext=(-60, 8), textcoords="offset points",
                        color="#c62828", fontsize=8, fontweight="bold")
        ax.set_title(titulo, fontsize=10, loc="left")
        ax.ticklabel_format(style="plain")
    fig.suptitle("Validaciones geoespaciales · F5 subcuencas y F4 estaciones (EPSG:32617) · EST-040 en (0,0) queda sin geometría",
                 fontsize=11, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(SALIDA / "3_validacion_geoespacial.png", dpi=130)
    plt.close(fig)
    print("Capturas en", SALIDA)


if __name__ == "__main__":
    main()
