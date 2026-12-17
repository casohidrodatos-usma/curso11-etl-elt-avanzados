"""
validaciones_calidad.py · Punto de partida del Laboratorio No. 2 (caso HidroDatos)

Complete la matriz de reglas del cuaderno y tradúzcala a este esquema.
Las reglas marcadas con TODO son las que el participante debe agregar.
"""
import pandas as pd
import pandera as pa
from pandera import Check, Column

ESTACIONES_VALIDAS = {f"EST-{n:03d}" for n in range(1, 41)}   # TODO: leerlas de silver.estaciones


def preparar_tipos(df):
    """Convierte el texto crudo de Bronze a tipos de dato. Lo que no se pueda convertir queda vacío (NaN/NaT)
    y será detectado por las reglas de nulidad."""
    df = df.copy()
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce", format="%Y-%m-%dT%H:%M:%S")
    for c in ["lluvia_mm", "nivel_m", "temp_c"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


esquema_lecturas = pa.DataFrameSchema(
    {
        "estacion_id": Column(str, [Check.str_matches(r"^EST-\d{3}$"),
                                    Check.isin(ESTACIONES_VALIDAS)]),          # integridad referencial
        "ts": Column("datetime64[ns]", Check.le(pd.Timestamp.now()), nullable=False),
        "lluvia_mm": Column(float, Check.in_range(0, 200), nullable=False),
        "nivel_m": Column(float, Check.in_range(0, 15), nullable=True),
        "temp_c": Column(float, Check.in_range(10, 45), nullable=True),
        # TODO: agregue al menos 3 reglas más de su matriz (p. ej., variación brusca, huecos, frescura)
    },
    unique=["estacion_id", "ts"],
    coerce=False,
)


def validar(df_bronze):
    """Devuelve (validos, rechazados, fallas). rechazados incluye la columna _regla."""
    df = preparar_tipos(df_bronze)
    try:
        validos = esquema_lecturas.validate(df, lazy=True)
        return validos, df.iloc[0:0], pd.DataFrame()
    except pa.errors.SchemaErrors as err:
        fallas = err.failure_cases
        idx = fallas["index"].dropna().unique()
        motivo = (fallas.dropna(subset=["index"]).groupby("index")
                  .apply(lambda g: "; ".join(f"{c}:{k}" for c, k in zip(g["column"], g["check"]))))
        rechazados = df_bronze.loc[idx].copy()
        rechazados["_regla"] = motivo.reindex(idx).values
        return df.drop(index=idx), rechazados, fallas


if __name__ == "__main__":
    muestra = pd.read_csv("../01_datasets/F3_lecturas_api/muestra_actividad_2_1.csv", dtype=str).drop(columns="n")
    muestra["ts"] = muestra["ts"].str.replace(" ", "T") + ":00"
    v, r, f = validar(muestra)
    print(f"Válidos: {len(v)} · Rechazados: {len(r)}")
    print(r[["estacion_id", "ts", "lluvia_mm", "temp_c", "_regla"]].to_string())
