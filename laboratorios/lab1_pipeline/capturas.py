"""
Laboratorio No. 1 · Capturas de las tablas Bronze, Silver y Gold (evidencia pedida en el cuaderno, pág. 11).

Consulta la base hidrodatos y genera imágenes en evidencias/capturas/:
    1_bronze.png   conteos por tabla y muestra del dato crudo con sus columnas técnicas
    2_silver.png   conteos y muestras estandarizadas (estados, fechas ISO 8601, EPSG:32617)
    3_gold.png     muestras de los dos productos Gold
    4_mapa_gold_lluvia.png  lluvia acumulada por subcuenca (unión espacial estación-subcuenca)

Uso (desde la raíz del repositorio):  python laboratorios/lab1_pipeline/capturas.py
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
import etl_hidrodatos as etl   # noqa: E402

SALIDA = Path(__file__).resolve().parent / "evidencias" / "capturas"
MORADO, GRIS = "#6f2c9f", "#f3f0f7"
COLOR_CAPA = {"Bronze": "#9c5b2e", "Silver": "#6b7280", "Gold": "#a8860c"}


def q(sql):
    with etl.engine.begin() as cx:
        return pd.read_sql(text(sql), cx)


def dibujar_tabla(ax, df, titulo, color, tam=8):
    ax.axis("off")
    ax.set_title(titulo, loc="left", fontsize=10.5, color=color, fontweight="bold", pad=6)
    t = ax.table(cellText=df.astype(str).values, colLabels=list(df.columns), loc="upper left", cellLoc="left",
                 colLoc="left")
    t.auto_set_font_size(False)
    t.set_fontsize(tam)
    t.auto_set_column_width(list(range(len(df.columns))))
    for (fila, _), celda in t.get_celld().items():
        celda.set_edgecolor("#c9c2d6")
        if fila == 0:
            celda.set_facecolor(color)
            celda.get_text().set_color("white")
            celda.get_text().set_fontweight("bold")
        elif fila % 2 == 0:
            celda.set_facecolor(GRIS)
    t.scale(1, 1.35)


def figura(capa, bloques, nombre, alto=9):
    fig, axes = plt.subplots(len(bloques), 1, figsize=(15, alto),
                             gridspec_kw={"height_ratios": [max(2, len(b[1]) + 1.5) for b in bloques]})
    fig.text(0.01, 1 - 0.32 / alto, f"Capa {capa} · base hidrodatos (PostgreSQL 17 + PostGIS 3.7)", fontsize=14,
             fontweight="bold", color=COLOR_CAPA[capa], va="top")
    fig.text(0.01, 1 - 0.62 / alto,
             f"Caso HidroDatos · Curso 11 · Laboratorio No. 1 · consulta del {datetime.now():%Y-%m-%d %H:%M}",
             fontsize=9, color="#555", va="top")
    for ax, (titulo, df) in zip(axes if len(bloques) > 1 else [axes], bloques):
        dibujar_tabla(ax, df, titulo, COLOR_CAPA[capa])
    fig.tight_layout(rect=(0, 0, 1, 1 - 0.85 / alto))
    fig.savefig(SALIDA / nombre, dpi=130)
    plt.close(fig)


def conteos(esquema):
    return q(f"""SELECT c.relname AS tabla, c.reltuples::bigint AS filas_aprox
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = '{esquema}' AND c.relkind = 'r' ORDER BY 1""")


def conteo_exacto(esquema, tablas):
    filas = []
    for t in tablas:
        n = q(f"SELECT COUNT(*) AS n FROM {esquema}.{t}")["n"].iloc[0]
        filas.append({"tabla": f"{esquema}.{t}", "filas": f"{n:,}".replace(",", " ")})
    return pd.DataFrame(filas)


def main():
    SALIDA.mkdir(parents=True, exist_ok=True)

    # ---- Bronze
    tb = conteo_exacto("bronze", ["ordenes_trabajo", "activos_catalogo", "lecturas_api", "estaciones", "subcuencas"])
    tb["contenido"] = ["F1 · append por ejecución (incremental)", "F2 · reemplazo completo",
                       "F3 · append por ejecución (incremental)", "F4 · reemplazo (EPSG:32617 original)",
                       "F5 · reemplazo (EPSG:4326 original)"]
    lect = q(r"""(SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c, _fuente, _fecha_ingesta::text AS _fecha_ingesta,
                         left(_id_ejecucion, 30) AS _id_ejecucion, left(_hash_registro, 12) || '…' AS _hash_registro
                  FROM bronze.lecturas_api WHERE ts ~ '^\d{2}/' OR lluvia_mm LIKE '%,%' LIMIT 3)
                 UNION ALL
                 (SELECT estacion_id, ts, lluvia_mm, nivel_m, temp_c, _fuente, _fecha_ingesta::text,
                         left(_id_ejecucion, 30), left(_hash_registro, 12) || '…'
                  FROM bronze.lecturas_api WHERE lluvia_mm::text ~ '^-' OR lluvia_mm = 'None' LIMIT 3)""")
    lect["_fecha_ingesta"] = lect["_fecha_ingesta"].str[:19]
    ordb = q("""SELECT id_orden, id_activo, estado, fecha_cierre::text, _fuente, left(_id_ejecucion, 30) AS _id_ejecucion,
                       left(_hash_registro, 12) || '…' AS _hash_registro
                FROM bronze.ordenes_trabajo WHERE estado IN ('Cerrada', 'CERRADO', 'en_proceso', 'abierta') LIMIT 4""")
    figura("Bronze", [("Tablas de Bronze (dato crudo + columnas técnicas)", tb),
                      ("bronze.lecturas_api · el dato se guarda tal como llegó (fechas dd/mm, coma decimal, nulos, negativos)", lect),
                      ("bronze.ordenes_trabajo · estados sin homologar", ordb)], "1_bronze.png", alto=9.5)

    # ---- Silver
    ts = conteo_exacto("silver", ["ordenes_trabajo", "activos", "lecturas", "estaciones", "subcuencas"])
    ts["transformación principal"] = ["Estados homologados; UPSERT por id_orden", "Tipos y fechas estandarizados; sin duplicados",
                                      "Coma decimal y fechas a ISO 8601; sin duplicados", "Point EPSG:32617",
                                      "Reproyectadas 4326 → 32617; geometrías válidas"]
    est = q("SELECT estado, COUNT(*) AS ordenes FROM silver.ordenes_trabajo GROUP BY 1 ORDER BY 2 DESC")
    act = q("SELECT tipo_activo, COUNT(*) AS activos FROM silver.activos GROUP BY 1 ORDER BY 2 DESC")
    lec = q("""SELECT estacion_id, ts::text AS ts, lluvia_mm, nivel_m, temp_c FROM silver.lecturas
               WHERE (estacion_id, ts) IN (SELECT 'EST-018', '2026-10-19 00:45'::timestamp
                                           UNION ALL SELECT estacion_id, ts FROM silver.lecturas LIMIT 3)""")
    sub = q("""SELECT id_subcuenca, nombre, area_km2, ST_SRID(geom) AS srid, ST_IsValid(geom) AS valida,
                      GeometryType(geom) AS tipo FROM silver.subcuencas ORDER BY 1 LIMIT 4""")
    figura("Silver", [("Tablas de Silver", ts), ("silver.ordenes_trabajo · 10 formas de escribir → 3 estados", est),
                      ("silver.activos · 22 variantes → 8 tipos", act), ("silver.lecturas · tipos numéricos y fechas ISO 8601", lec),
                      ("silver.subcuencas · EPSG:32617 y geometrías válidas", sub)], "2_silver.png", alto=13)

    # ---- Gold
    tg = conteo_exacto("gold", ["disponibilidad_activos_diaria", "lluvia_subcuenca_diaria"])
    disp = q("""SELECT fecha::text, id_activo, tipo_activo, id_subcuenca, ordenes_abiertas, ordenes_cerradas,
                       horas_fuera_servicio FROM gold.disponibilidad_activos_diaria
                WHERE id_subcuenca IS NOT NULL ORDER BY horas_fuera_servicio DESC LIMIT 5""")
    llu = q("""SELECT fecha::text, id_subcuenca, nombre, lluvia_acumulada_mm, nivel_max_m, n_estaciones,
                      GeometryType(geom) || ' ' || ST_SRID(geom) AS geom
               FROM gold.lluvia_subcuenca_diaria ORDER BY fecha DESC, id_subcuenca LIMIT 6""")
    figura("Gold", [("Productos Gold", tg),
                    ("gold.disponibilidad_activos_diaria · activo → estación → subcuenca (top 5 por horas fuera de servicio)", disp),
                    ("gold.lluvia_subcuenca_diaria · unión espacial estación–subcuenca (ST_Within)", llu)], "3_gold.png", alto=8)

    # ---- Mapa de Gold
    subc = gpd.read_postgis(text("""SELECT s.id_subcuenca, s.nombre, s.geom, SUM(g.lluvia_acumulada_mm) AS lluvia_total
                                    FROM silver.subcuencas s LEFT JOIN gold.lluvia_subcuenca_diaria g USING (id_subcuenca)
                                    GROUP BY 1, 2, 3"""), etl.engine, geom_col="geom")
    estac = gpd.read_postgis(text("""SELECT e.estacion_id, e.geom,
                                            EXISTS (SELECT 1 FROM silver.subcuencas s WHERE ST_Within(e.geom, s.geom)) AS dentro
                                     FROM silver.estaciones e WHERE NOT (ST_X(e.geom) = 0 AND ST_Y(e.geom) = 0)"""),
                             etl.engine, geom_col="geom")
    fig, ax = plt.subplots(figsize=(11, 8.5))
    subc.plot(ax=ax, column="lluvia_total", cmap="Blues", edgecolor="#444", linewidth=0.8, legend=True,
              legend_kwds={"label": "Lluvia acumulada 18–31 oct 2026 (mm, promedio por estación)", "shrink": 0.7})
    for _, r in subc.iterrows():
        p = r.geom.representative_point()
        ax.annotate(r.id_subcuenca, (p.x, p.y), ha="center", fontsize=8, color="#222")
    estac[estac.dentro].plot(ax=ax, color="#a8860c", markersize=22, edgecolor="black", linewidth=0.4,
                             label="Estación dentro de una subcuenca")
    fuera = estac[~estac.dentro]
    fuera.plot(ax=ax, color="#c62828", marker="X", markersize=60, label="Estación fuera de la cuenca")
    for _, r in fuera.iterrows():
        ax.annotate(r.estacion_id, (r.geom.x, r.geom.y), xytext=(6, 6), textcoords="offset points", color="#c62828",
                    fontsize=9, fontweight="bold")
    ax.set_title("gold.lluvia_subcuenca_diaria · lluvia acumulada por subcuenca (EPSG:32617)\n"
                 "EST-040 en (0,0) no se dibuja; EST-038 queda fuera de la cuenca y no aporta a ninguna subcuenca",
                 fontsize=11, loc="left")
    ax.set_xlabel("Este (m) · UTM 17N")
    ax.set_ylabel("Norte (m)")
    ax.legend(loc="lower left", fontsize=8)
    ax.ticklabel_format(style="plain")
    fig.tight_layout()
    fig.savefig(SALIDA / "4_mapa_gold_lluvia.png", dpi=130)
    plt.close(fig)
    print("Capturas en", SALIDA)


if __name__ == "__main__":
    main()
