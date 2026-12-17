"""
Actividad 2.1 · Caza de errores en un lote de lecturas (caso HidroDatos)

Aplica al extracto del cuaderno (recursos/01_datasets/F3_lecturas_api/muestra_actividad_2_1.csv)
las reglas propuestas para cada problema y muestra qué regla falla en cada registro y su dimensión de
calidad (dimensiones y umbrales de la diapositiva 5 de la Sesión 2).

Uso (desde la raíz del repositorio):
    python actividades/sesion_2/actividad_2_1/caza_errores.py
"""
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[3]
MUESTRA = RAIZ / "recursos" / "01_datasets" / "F3_lecturas_api" / "muestra_actividad_2_1.csv"
ESTACIONES_F4 = {f"EST-{n:03d}" for n in range(1, 41)}   # catálogo F4: EST-001 a EST-040
FECHA_CARGA = pd.Timestamp("2026-12-16")                  # momento de la validación

# (regla, dimensión, función que devuelve True si el registro CUMPLE)
REGLAS = [
    ("Clave única (estacion_id, ts)", "Unicidad",
     lambda d: ~d.duplicated(subset=["estacion_id", "ts_iso"], keep="first")),
    ("lluvia_mm obligatoria (no nula)", "Completitud",
     lambda d: d["lluvia_mm"].notna()),
    ("ts en ISO 8601 (AAAA-MM-DD HH:MM)", "Validez de formato",
     lambda d: d["ts"].str.match(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?$")),
    ("lluvia_mm numérica con punto decimal", "Validez de formato",
     lambda d: d["lluvia_mm"].isna() | d["lluvia_mm"].str.match(r"^-?\d+(\.\d+)?$")),
    ("0 <= lluvia_mm <= 200 mm por intervalo", "Validez de rangos",
     lambda d: d["lluvia_num"].isna() | d["lluvia_num"].between(0, 200)),
    ("10 <= temp_c <= 45 °C", "Validez de rangos",
     lambda d: d["temp_c"].astype(float).between(10, 45)),
    ("ts no futura (ts <= fecha de carga)", "Validez de rangos",
     lambda d: d["ts_iso"].isna() | (d["ts_iso"] <= FECHA_CARGA)),
    ("estacion_id existe en el catálogo F4", "Integridad referencial",
     lambda d: d["estacion_id"].isin(ESTACIONES_F4)),
]


def preparar(df):
    d = df.copy()
    # Para comparar duplicados y fechas se interpreta ts en cualquiera de los dos formatos vistos
    iso = pd.to_datetime(d["ts"], format="%Y-%m-%d %H:%M", errors="coerce")
    d["ts_iso"] = iso.fillna(pd.to_datetime(d["ts"], format="%d/%m/%Y %H:%M", errors="coerce"))
    d["lluvia_num"] = pd.to_numeric(d["lluvia_mm"].str.replace(",", ".", regex=False), errors="coerce")
    return d


def main():
    df = pd.read_csv(MUESTRA, dtype=str)
    d = preparar(df)
    filas = []
    for regla, dimension, cumple in REGLAS:
        ok = cumple(d)
        for n in d.loc[~ok, "n"]:
            filas.append({"#": int(n), "regla incumplida": regla, "dimensión": dimension})
    res = pd.DataFrame(filas).sort_values("#")
    print(df.to_string(index=False), "\n")
    print(res.to_string(index=False))
    limpios = sorted(set(d["n"].astype(int)) - set(res["#"]))
    print("\nRegistros sin problemas:", limpios)
    res.to_csv(Path(__file__).with_name("resultado_caza_errores.csv"), index=False, encoding="utf-8")


if __name__ == "__main__":
    main()
