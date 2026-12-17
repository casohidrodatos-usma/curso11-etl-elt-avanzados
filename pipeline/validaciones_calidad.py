"""
validaciones_calidad.py · Laboratorio No. 2 (caso HidroDatos) · versión del equipo

Traduce a Pandera la matriz de reglas del equipo, que sale del contrato de datos de la Actividad 2.2
(actividades/sesion_2/actividad_2_2/contrato_datos_lecturas.yaml). Validación completa (lazy=True).

Severidad (diapositiva 9 de la Sesión 2):
    crítica     -> el registro va a quarantine.lecturas_rechazadas
    advertencia -> el registro pasa a Silver y la falla queda registrada (quarantine.lecturas_advertencias)

Las reglas de formato se evalúan sobre el texto crudo de Bronze (columnas _fmt_*), para que cada falla se atribuya a
su dimensión: un "7,5" es un error de formato, no de completitud.
"""
import re

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Check, Column

# id de regla -> (campo, dimensión, tipo en la matriz, criterio, severidad) · mismo orden que la matriz del cuaderno
REGLAS = {
    "R01": ("lluvia_mm", "Validez de rangos", "Rango", "0 <= lluvia_mm <= 200 mm por intervalo de 15 min", "Crítica"),
    "R02": ("geometry (F5)", "Validez geoespacial", "Geoespacial", "Geometría válida y CRS = EPSG:32617", "Crítica"),
    "R03": ("estacion_id", "Validez de formato", "Formato", "Patrón ^EST-\\d{3}$", "Crítica"),
    "R04": ("estacion_id", "Integridad referencial", "Integridad referencial", "Existe en silver.estaciones (F4)", "Crítica"),
    "R05": ("estacion_id + ts", "Unicidad", "Unicidad", "Sin duplicados por (estacion_id, ts); se conserva el primero", "Crítica"),
    "R06": ("lluvia_mm", "Completitud", "Completitud", "lluvia_mm obligatoria (no nula)", "Crítica"),
    "R07": ("ts", "Validez de formato", "Formato", "ISO 8601 AAAA-MM-DDTHH:MM:SS", "Crítica"),
    "R08": ("lluvia_mm", "Validez de formato", "Formato", "Número con punto decimal (no '7,5')", "Crítica"),
    "R09": ("ts", "Validez de rangos", "Rango", "No futura y múltiplo de 15 minutos", "Crítica"),
    "R10": ("temp_c, nivel_m", "Validez de rangos", "Rango", "10 <= temp_c <= 45 °C y 0 <= nivel_m <= 15 m", "Advertencia"),
    "R11": ("geometry (F4)", "Validez geoespacial", "Geoespacial", "Coordenadas no nulas y distintas de (0,0)", "Crítica"),
    "R12": ("geometry (F4)", "Validez geoespacial", "Geoespacial", "Estación dentro del área de la cuenca (F5)", "Advertencia"),
}
REGLAS_LECTURAS = [r for r in REGLAS if r not in ("R02", "R11", "R12")]

PATRON_ESTACION = r"^EST-\d{3}$"
PATRON_TS_ISO = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$"
PATRON_NUMERO = r"^-?\d+(\.\d+)?$"
NULOS = {"", "None", "nan", "NaN", "null", "NULL"}


def _texto(serie):
    return serie.astype("string").str.strip().where(lambda s: ~s.isin(NULOS))


def preparar_tipos(df_bronze):
    """Convierte el texto crudo de Bronze a tipos de dato, sin "arreglar" nada: lo que no cumple el formato del
    contrato queda vacío (NaN/NaT) y se marca en las columnas _fmt_* para la regla de formato correspondiente."""
    crudo_ts, crudo_lluvia = _texto(df_bronze["ts"]), _texto(df_bronze["lluvia_mm"])
    df = pd.DataFrame(index=df_bronze.index)
    df["estacion_id"] = _texto(df_bronze["estacion_id"]).fillna("")
    df["ts"] = pd.to_datetime(crudo_ts, format="%Y-%m-%dT%H:%M:%S", errors="coerce").astype("datetime64[ns]")
    df["lluvia_mm"] = pd.to_numeric(crudo_lluvia.where(crudo_lluvia.str.match(PATRON_NUMERO, na=False)), errors="coerce")
    df["nivel_m"] = pd.to_numeric(_texto(df_bronze["nivel_m"]), errors="coerce")
    df["temp_c"] = pd.to_numeric(_texto(df_bronze["temp_c"]), errors="coerce")
    df["_lluvia_presente"] = crudo_lluvia.notna()
    df["_fmt_ts"] = crudo_ts.str.match(PATRON_TS_ISO, na=False)
    df["_fmt_lluvia"] = crudo_lluvia.isna() | crudo_lluvia.str.match(PATRON_NUMERO, na=False)
    return df


def regla(rid, funcion):
    """Check de Pandera con el id de la matriz como nombre (así cada falla se atribuye a su regla)."""
    return Check(funcion, name=rid, error=rid)


def esquema_criticas(estaciones_validas, ahora):
    validas = set(estaciones_validas)
    return pa.DataFrameSchema(
        {
            "estacion_id": Column(str, [
                regla("R03", lambda s: s.str.match(PATRON_ESTACION)),
                regla("R04", lambda s: s.isin(validas)),
            ]),
            # el ts no interpretable se atribuye a R07 (formato); aquí solo se evalúan los ts válidos
            "ts": Column("datetime64[ns]", [
                regla("R09", lambda s: (s <= ahora) & (s.dt.minute % 15 == 0) & (s.dt.second == 0)),
            ], nullable=True),
            "lluvia_mm": Column(float, [regla("R01", lambda s: s.between(0, 200))], nullable=True),
            "_lluvia_presente": Column(bool, regla("R06", lambda s: s)),
            "_fmt_ts": Column(bool, regla("R07", lambda s: s)),
            "_fmt_lluvia": Column(bool, regla("R08", lambda s: s)),
        },
        checks=[regla("R05", lambda d: ~d.duplicated(subset=["estacion_id", "ts"], keep="first") | d["ts"].isna())],
        coerce=False,
    )


esquema_advertencias = pa.DataFrameSchema(
    {
        "temp_c": Column(float, regla("R10", lambda s: s.between(10, 45)), nullable=True),
        "nivel_m": Column(float, regla("R10", lambda s: s.between(0, 15)), nullable=True),
    },
    coerce=False,
)


def _fallas_por_registro(esquema, df):
    """Valida en modo lazy y devuelve {índice: [reglas incumplidas]}."""
    try:
        esquema.validate(df, lazy=True)
        return {}
    except pa.errors.SchemaErrors as err:
        fc = err.failure_cases.dropna(subset=["index"])
        fallas = {}
        for idx, regla in zip(fc["index"], fc["check"]):
            regla = re.match(r"R\d{2}", str(regla)).group(0) if re.match(r"R\d{2}", str(regla)) else str(regla)
            fallas.setdefault(int(idx), [])
            if regla not in fallas[int(idx)]:
                fallas[int(idx)].append(regla)
        return fallas


def validar(df_bronze, estaciones_validas, ahora=None):
    """Devuelve (validos, rechazados, advertencias, conteo_por_regla).
    validos: registros tipados sin fallas críticas (incluye los que solo tienen advertencias).
    rechazados / advertencias: registro crudo + _regla (principal), _reglas (todas) y _motivo."""
    ahora = ahora or pd.Timestamp.now()
    df_bronze = df_bronze.reset_index(drop=True)
    df = preparar_tipos(df_bronze)
    criticas = _fallas_por_registro(esquema_criticas(estaciones_validas, ahora), df)
    advert = _fallas_por_registro(esquema_advertencias, df)

    def anotar(fallas):
        idx = sorted(fallas)
        out = df_bronze.loc[idx].copy()
        out["_reglas"] = [sorted(fallas[i]) for i in idx]
        out["_regla"] = [sorted(fallas[i])[0] for i in idx]
        out["_motivo"] = ["; ".join(f"{r}: {REGLAS[r][3]}" for r in sorted(fallas[i])) for i in idx]
        return out

    rechazados, advertencias = anotar(criticas), anotar(advert)
    validos = df.drop(index=list(criticas))[["estacion_id", "ts", "lluvia_mm", "nivel_m", "temp_c"]]
    conteo = {r: 0 for r in REGLAS_LECTURAS}
    for fallas in (criticas, advert):
        for reglas in fallas.values():
            for r in reglas:
                conteo[r] = conteo.get(r, 0) + 1
    return validos, rechazados, advertencias, conteo


def metricas_por_dimension(total, rechazados, advertencias):
    """Por dimensión: total de registros del lote y cuántos no tienen ninguna falla de esa dimensión."""
    con_falla = {}
    for df in (rechazados, advertencias):
        for idx, reglas in zip(df.index, df["_reglas"]):
            for r in reglas:
                con_falla.setdefault(REGLAS[r][1], set()).add(idx)
    dims = ["Completitud", "Unicidad", "Validez de rangos", "Validez de formato", "Integridad referencial"]
    return {d: {"total": total, "validos": total - len(con_falla.get(d, ())),
                "reglas": ", ".join(r for r in REGLAS_LECTURAS if REGLAS[r][1] == d)} for d in dims}


if __name__ == "__main__":
    from pathlib import Path
    muestra = pd.read_csv(Path(__file__).resolve().parents[1] / "recursos" / "01_datasets" / "F3_lecturas_api" /
                          "muestra_actividad_2_1.csv", dtype=str, keep_default_na=False).drop(columns="n")
    muestra["ts"] = muestra["ts"].str.replace(r"^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2})$", r"\1T\2:00", regex=True)
    v, r, a, c = validar(muestra, {f"EST-{n:03d}" for n in range(1, 41)}, pd.Timestamp("2026-12-16"))
    print(f"Válidos: {len(v)} · Rechazados: {len(r)} · Con advertencia: {len(a)}")
    print(r[["estacion_id", "ts", "lluvia_mm", "temp_c", "_reglas"]].to_string())
    print(a[["estacion_id", "ts", "temp_c", "_reglas"]].to_string())
