"""
Actividad 1.3 · Perfilado de las fuentes del caso HidroDatos.

Equivalente sin dependencias (solo Python estándar) del código de apoyo del cuaderno:
    perfil(df, clave) -> filas, columnas, max_%_nulos, duplicados_clave
    gpd.read_file(...).crs / (~gdf.is_valid).sum()

Se usa porque el equipo de trabajo no tiene pandas/GeoPandas instalados. Los valores
considerados nulos son los mismos que pandas.read_csv trata como NaN por defecto.

Uso:  python perfilado_fuentes.py   (genera perfil_fuentes.json y perfil_fuentes.md)
"""
import csv
import json
import re
import sqlite3
import struct
from collections import Counter
from datetime import datetime
from pathlib import Path

AQUI = Path(__file__).resolve().parent
REC = AQUI.parents[2] / "recursos"  # raíz del repositorio / recursos
F1 = REC / "02_base_de_datos" / "datos" / "ordenes_trabajo.csv"
F2 = REC / "01_datasets" / "F2_activos" / "activos_catalogo.csv"
F3 = REC / "01_datasets" / "F3_lecturas_api" / "lecturas_api.csv"
F4 = REC / "01_datasets" / "F4_estaciones" / "estaciones.gpkg"
F5 = REC / "01_datasets" / "F5_subcuencas" / "subcuencas.shp"

# Valores que pandas.read_csv interpreta como NaN por defecto
NA_PANDAS = {"", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND",
             "1.#QNAN", "<NA>", "N/A", "NA", "NULL", "NaN", "None", "n/a", "nan", "null"}


# ------------------------------------------------------------------------------------------
# Perfil tabular (equivalente a la función perfil() del cuaderno)
# ------------------------------------------------------------------------------------------
def leer_csv(ruta):
    with open(ruta, encoding="utf-8-sig", newline="") as f:
        filas = list(csv.DictReader(f))
    return filas, list(filas[0].keys()) if filas else []


def perfil(filas, columnas, clave):
    n = len(filas)
    nulos = {c: sum(1 for r in filas if (r.get(c) or "").strip() in NA_PANDAS) for c in columnas}
    pct = {c: round(v / n * 100, 1) for c, v in nulos.items()}
    claves = Counter(tuple(r[k] for k in clave) for r in filas)
    dup = sum(v - 1 for v in claves.values() if v > 1)          # = df.duplicated(subset=clave).sum()
    dup_total = sum(1 for r in filas) - len({tuple(r.values()) for r in filas})  # filas idénticas
    col_max = max(pct, key=pct.get)
    return {"filas": n, "columnas": len(columnas), "max_%_nulos": pct[col_max],
            "columna_max_nulos": col_max, "nulos_por_columna": {c: v for c, v in nulos.items() if v},
            "duplicados_clave": dup, "filas_identicas": dup_total}


def valores(filas, col, top=15):
    return Counter((r[col] or "").strip() for r in filas).most_common(top)


def a_fecha(s):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%d/%m/%Y %H:%M", "%d/%m/%Y"):
        try:
            return datetime.strptime(s.strip(), fmt)
        except (ValueError, AttributeError):
            pass
    return None


def a_num(s):
    try:
        return float(s.replace(",", ".") if isinstance(s, str) else s)
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------------------------------
# Geometría: lectura de GeoPackage y Shapefile + validación básica (equivalente a is_valid)
# ------------------------------------------------------------------------------------------
def gpkg_geom(blob):
    """Decodifica una geometría GeoPackage (encabezado GP + WKB). Devuelve (tipo, coords)."""
    flags = blob[3]
    env = (flags >> 1) & 7
    off = 8 + {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}[env]
    vacio = (flags >> 4) & 1
    wkb = blob[off:]
    bo = "<" if wkb[0] == 1 else ">"
    gtype = struct.unpack(bo + "I", wkb[1:5])[0] % 1000
    if gtype == 1:
        x, y = struct.unpack(bo + "dd", wkb[5:21])
        return "Point", (x, y), bool(vacio)
    return "Tipo %d" % gtype, None, bool(vacio)


def _segs_cruzan(p1, p2, p3, p4):
    def orient(a, b, c):
        v = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
        return 0 if abs(v) < 1e-12 else (1 if v > 0 else -1)
    o1, o2, o3, o4 = orient(p1, p2, p3), orient(p1, p2, p4), orient(p3, p4, p1), orient(p3, p4, p2)
    return o1 * o2 < 0 and o3 * o4 < 0


def area_anillo(r):
    return sum(r[i][0] * r[i + 1][1] - r[i + 1][0] * r[i][1] for i in range(len(r) - 1)) / 2


def validar_anillo(r):
    """Problemas que GEOS marcaría como inválidos: anillo abierto, < 4 puntos, área 0, autointersección."""
    probs = []
    if len(r) < 4:
        probs.append("menos de 4 vértices")
    if r[0] != r[-1]:
        probs.append("anillo no cerrado")
    if abs(area_anillo(r)) < 1e-15:
        probs.append("área cero")
    n = len(r) - 1
    for i in range(n):
        for j in range(i + 2, n):
            if i == 0 and j == n - 1:
                continue
            if _segs_cruzan(r[i], r[i + 1], r[j], r[j + 1]):
                probs.append("autointersección (segmentos %d y %d)" % (i, j))
                return probs
    return probs


def utm_a_wgs84(x, y, zona=17, norte=True):
    """Inversa de la proyección UTM (equivalente a to_crs(4326) desde EPSG:32617)."""
    import math
    a, f, k0 = 6378137.0, 1 / 298.257223563, 0.9996
    e2 = f * (2 - f); ep2 = e2 / (1 - e2)
    x -= 500000.0
    if not norte:
        y -= 10000000.0
    m = y / k0
    mu = m / (a * (1 - e2 / 4 - 3 * e2 ** 2 / 64 - 5 * e2 ** 3 / 256))
    e1 = (1 - math.sqrt(1 - e2)) / (1 + math.sqrt(1 - e2))
    phi1 = (mu + (3 * e1 / 2 - 27 * e1 ** 3 / 32) * math.sin(2 * mu)
            + (21 * e1 ** 2 / 16 - 55 * e1 ** 4 / 32) * math.sin(4 * mu)
            + (151 * e1 ** 3 / 96) * math.sin(6 * mu))
    n1 = a / math.sqrt(1 - e2 * math.sin(phi1) ** 2)
    t1 = math.tan(phi1) ** 2; c1 = ep2 * math.cos(phi1) ** 2
    r1 = a * (1 - e2) / (1 - e2 * math.sin(phi1) ** 2) ** 1.5
    d = x / (n1 * k0)
    lat = phi1 - (n1 * math.tan(phi1) / r1) * (d ** 2 / 2 - (5 + 3 * t1 + 10 * c1 - 4 * c1 ** 2 - 9 * ep2) * d ** 4 / 24
                                                + (61 + 90 * t1 + 298 * c1 + 45 * t1 ** 2 - 252 * ep2 - 3 * c1 ** 2) * d ** 6 / 720)
    lon = (d - (1 + 2 * t1 + c1) * d ** 3 / 6 + (5 - 2 * c1 + 28 * t1 - 3 * c1 ** 2 + 8 * ep2 + 24 * t1 ** 2) * d ** 5 / 120) \
        / math.cos(phi1)
    return math.degrees(lon) + (zona - 1) * 6 - 180 + 3, math.degrees(lat)


def punto_en_poligono(pt, anillos):
    """Regla par-impar sobre todos los anillos (exterior + huecos)."""
    x, y = pt
    dentro = False
    for r in anillos:
        for i in range(len(r) - 1):
            (x1, y1), (x2, y2) = r[i], r[i + 1]
            if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
                dentro = not dentro
    return dentro


def leer_shp(ruta):
    data = Path(ruta).read_bytes()
    pos, geoms = 100, []
    while pos < len(data):
        _, largo = struct.unpack(">ii", data[pos:pos + 8])
        rec = data[pos + 8:pos + 8 + largo * 2]
        pos += 8 + largo * 2
        tipo = struct.unpack("<i", rec[:4])[0]
        if tipo == 0:
            geoms.append(None); continue
        nparts, npts = struct.unpack("<ii", rec[36:44])
        partes = list(struct.unpack("<%di" % nparts, rec[44:44 + 4 * nparts])) + [npts]
        base = 44 + 4 * nparts
        pts = [struct.unpack("<dd", rec[base + 16 * i: base + 16 * i + 16]) for i in range(npts)]
        geoms.append([pts[partes[k]:partes[k + 1]] for k in range(nparts)])
    return geoms


def leer_dbf(ruta):
    data = Path(ruta).read_bytes()
    nrec, hlen, rlen = struct.unpack("<IHH", data[4:12])
    campos, p = [], 32
    while data[p] != 0x0D:
        nombre = data[p:p + 11].split(b"\x00")[0].decode()
        campos.append((nombre, data[p + 16]))
        p += 32
    filas = []
    for i in range(nrec):
        r = data[hlen + i * rlen: hlen + (i + 1) * rlen]
        if r[:1] == b"*":
            continue
        o, fila = 1, {}
        for nombre, ln in campos:
            fila[nombre] = r[o:o + ln].decode("utf-8", "replace").strip(); o += ln
        filas.append(fila)
    return filas, [c for c, _ in campos]


# ------------------------------------------------------------------------------------------
def main():
    res = {}

    # F1 · Órdenes de trabajo (copia CSV de mant.ordenes_trabajo)
    f1, c1 = leer_csv(F1)
    p = perfil(f1, c1, ["id_orden"])
    p["estados"] = valores(f1, "estado")
    p["tipos_mantenimiento"] = valores(f1, "tipo_mantenimiento")
    upd = [a_fecha(r["updated_at"]) for r in f1]
    p["updated_at_min_max"] = [str(min(d for d in upd if d)), str(max(d for d in upd if d))]
    cerradas_sin_fecha = sum(1 for r in f1 if r["estado"].strip().upper().startswith("CERRAD")
                             and (r["fecha_cierre"] or "").strip() in NA_PANDAS)
    p["cerradas_sin_fecha_cierre"] = cerradas_sin_fecha
    p["cierre_antes_de_apertura"] = sum(1 for r in f1 if a_fecha(r["fecha_cierre"]) and a_fecha(r["fecha_apertura"])
                                        and a_fecha(r["fecha_cierre"]) < a_fecha(r["fecha_apertura"]))
    p["costo_negativo"] = sum(1 for r in f1 if (a_num(r["costo"]) or 0) < 0)
    res["F1"] = p

    # F2 · Catálogo de activos
    f2, c2 = leer_csv(F2)
    p = perfil(f2, c2, ["id_activo"])
    p["tipos"] = valores(f2, "tipo", 30)
    p["tipos_en_bruto"] = len({r["tipo"] for r in f2})
    p["tipos_con_espacios"] = sum(1 for r in f2 if r["tipo"] != r["tipo"].strip())
    p["criticidad"] = valores(f2, "criticidad")
    p["fecha_instalacion_no_iso"] = sum(1 for r in f2 if not re.match(r"^\d{4}-\d{2}-\d{2}$", r["fecha_instalacion"]))
    p["activos_unicos"] = len({r["id_activo"] for r in f2})
    res["F2"] = p
    f2b, c2b = leer_csv(REC / "01_datasets" / "F2_activos" / "activos_catalogo_v2_esquema_cambiado.csv")
    res["F2_v2_columnas"] = {"original": c2, "v2": c2b}

    # F3 · Lecturas de la API (copia CSV)
    f3, c3 = leer_csv(F3)
    p = perfil(f3, c3, ["estacion_id", "ts"])
    ts = [a_fecha(r["ts"]) for r in f3]
    p["ts_no_iso"] = sum(1 for r in f3 if not re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", r["ts"]))
    p["ts_min_max"] = [str(min(t for t in ts if t)), str(max(t for t in ts if t))]
    p["ts_futuras_vs_2026-12-16"] = sum(1 for t in ts if t and t > datetime(2026, 12, 16))
    p["estaciones"] = len({r["estacion_id"] for r in f3})
    lluvia = [a_num(r["lluvia_mm"]) for r in f3]
    nivel = [a_num(r["nivel_m"]) for r in f3]
    temp = [a_num(r["temp_c"]) for r in f3]
    p["lluvia_coma_decimal"] = dict(Counter(r["lluvia_mm"] for r in f3 if "," in (r["lluvia_mm"] or "")))
    p["lluvia_negativa"] = sum(1 for v in lluvia if v is not None and v < 0)
    p["lluvia_>200"] = sum(1 for v in lluvia if v is not None and v > 200)
    p["lluvia_min_max"] = [min(v for v in lluvia if v is not None), max(v for v in lluvia if v is not None)]
    p["nivel_min_max"] = [min(v for v in nivel if v is not None), max(v for v in nivel if v is not None)]
    p["temp_min_max"] = [min(v for v in temp if v is not None), max(v for v in temp if v is not None)]
    p["ts_no_multiplo_15min"] = sum(1 for t in ts if t and (t.minute % 15 or t.second))
    p["estacion_id_formato_invalido"] = sum(1 for r in f3 if not (len(r["estacion_id"]) == 7 and
                                            r["estacion_id"].startswith("EST-") and r["estacion_id"][4:].isdigit()))
    dias = Counter(t.date() for t in ts if t)
    p["dias"] = len(dias)
    p["lecturas_por_dia_min_max"] = [min(dias.values()), max(dias.values())]
    res["F3"] = p

    # F4 · Estaciones (GeoPackage)
    con = sqlite3.connect(F4)
    tabla, col_geom, srs = con.execute(
        "SELECT table_name, column_name, srs_id FROM gpkg_geometry_columns").fetchone()
    srs_nombre = con.execute("SELECT srs_name, organization, organization_coordsys_id FROM gpkg_spatial_ref_sys "
                             "WHERE srs_id=?", (srs,)).fetchone()
    cols4 = [r[1] for r in con.execute('PRAGMA table_info("%s")' % tabla)]
    filas4 = [dict(zip(cols4, r)) for r in con.execute('SELECT * FROM "%s"' % tabla)]
    con.close()
    atr4 = [{k: ("" if v is None else str(v)) for k, v in r.items() if k != col_geom} for r in filas4]
    p = perfil(atr4, [c for c in cols4 if c != col_geom], ["estacion_id"])
    puntos = [gpkg_geom(r[col_geom]) if r[col_geom] else (None, None, True) for r in filas4]
    p["tabla"] = tabla
    p["crs"] = "%s:%s (%s)" % (srs_nombre[1], srs_nombre[2], srs_nombre[0])
    p["geom_nulas_o_vacias"] = sum(1 for g in puntos if g[1] is None or g[2])
    p["puntos_en_0_0"] = [r["estacion_id"] for r, g in zip(filas4, puntos) if g[1] and g[1] == (0.0, 0.0)]
    xs = [g[1][0] for g in puntos if g[1] and g[1] != (0.0, 0.0)]
    ys = [g[1][1] for g in puntos if g[1] and g[1] != (0.0, 0.0)]
    p["extension_xy"] = [min(xs), min(ys), max(xs), max(ys)]
    p["coords"] = {r["estacion_id"]: g[1] for r, g in zip(filas4, puntos)}
    p["columnas_lista"] = cols4
    res["F4"] = p

    # F5 · Subcuencas (Shapefile)
    geoms = leer_shp(F5)
    atr5, cols5 = leer_dbf(F5.with_suffix(".dbf"))
    clave5 = "id_subcuen" if "id_subcuen" in cols5 else cols5[0]
    p = perfil(atr5, cols5, [clave5])
    p["crs"] = "EPSG:4326 (WGS 84 geográficas, según .prj)" if "WGS_1984" in F5.with_suffix(".prj").read_text() \
        else F5.with_suffix(".prj").read_text()
    invalidas = {}
    for a, g in zip(atr5, geoms):
        if g is None:
            invalidas[a[clave5]] = ["geometría nula"]; continue
        probs = [pr for anillo in g for pr in validar_anillo(anillo)]
        if probs:
            invalidas[a[clave5]] = probs
    p["geometrias_invalidas"] = len(invalidas)
    p["detalle_invalidas"] = invalidas
    allx = [pt[0] for g in geoms if g for an in g for pt in an]
    ally = [pt[1] for g in geoms if g for an in g for pt in an]
    p["extension_xy"] = [min(allx), min(ally), max(allx), max(ally)]
    p["columnas_lista"] = cols5
    p["clave"] = clave5
    res["F5"] = p

    # Cruce F4 x F5: estaciones fuera de toda subcuenca (tras reproyectar a EPSG:4326)
    fuera = []
    for est, xy in res["F4"]["coords"].items():
        if not xy or tuple(xy) == (0.0, 0.0):
            continue
        ll = utm_a_wgs84(*xy)
        if not any(g and punto_en_poligono(ll, g) for g in geoms):
            fuera.append((est, [round(ll[0], 5), round(ll[1], 5)]))
    res["F4"]["fuera_de_subcuencas"] = fuera

    # Cruce F3 x F4: estaciones con lecturas que no existen en el catálogo de estaciones
    est4 = set(res["F4"]["coords"])
    res["F3"]["estaciones_sin_catalogo"] = dict(Counter(r["estacion_id"] for r in f3 if r["estacion_id"] not in est4))
    res["F4"].pop("coords")

    # Resumen legible
    md = ["# Perfil de las fuentes · Actividad 1.3", "",
          "| Fuente | Filas | Clave | % nulos (máx.) | Duplicados | CRS / geometrías |", "|---|---|---|---|---|---|",
          "| F1 Órdenes | %d | id_orden | %.1f (%s) | %d | N/A |" % (res["F1"]["filas"], res["F1"]["max_%_nulos"], res["F1"]["columna_max_nulos"], res["F1"]["duplicados_clave"]),
          "| F2 Activos | %d | id_activo | %.1f | %d | N/A |" % (res["F2"]["filas"], res["F2"]["max_%_nulos"], res["F2"]["duplicados_clave"]),
          "| F3 Lecturas | %d | estacion_id + ts | %.1f (%s) | %d | N/A |" % (res["F3"]["filas"], res["F3"]["max_%_nulos"], res["F3"]["columna_max_nulos"], res["F3"]["duplicados_clave"]),
          "| F4 Estaciones | %d | estacion_id | %.1f | %d | %s · (0,0): %s · fuera: %s |" % (res["F4"]["filas"], res["F4"]["max_%_nulos"], res["F4"]["duplicados_clave"], res["F4"]["crs"], res["F4"]["puntos_en_0_0"], [e for e, _ in fuera]),
          "| F5 Subcuencas | %d | %s | %.1f | %d | %s · inválidas: %s |" % (res["F5"]["filas"], clave5, res["F5"]["max_%_nulos"], res["F5"]["duplicados_clave"], res["F5"]["crs"], res["F5"]["detalle_invalidas"]),
          ""]
    (AQUI / "perfil_fuentes.md").write_text("\n".join(md), encoding="utf-8")

    (AQUI / "perfil_fuentes.json").write_text(json.dumps(res, ensure_ascii=False, indent=2, default=str),
                                              encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1, default=str))


if __name__ == "__main__":
    main()
