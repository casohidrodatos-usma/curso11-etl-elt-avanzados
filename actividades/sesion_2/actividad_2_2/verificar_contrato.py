"""
Actividad 2.2 · Verifica que las reglas del contrato son medibles y que sus umbrales son realistas.

Aplica las reglas de contrato_datos_lecturas.yaml al lote completo de F3 (recursos/.../lecturas_api.csv) y calcula,
por regla y por día, el % de registros válidos y el volumen; luego evalúa el criterio de aceptación del lote.

Uso (desde la raíz del repositorio):  python actividades/sesion_2/actividad_2_2/verificar_contrato.py
"""
from pathlib import Path

import pandas as pd
import yaml

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[2]
F3 = RAIZ / "recursos" / "01_datasets" / "F3_lecturas_api" / "lecturas_api.csv"
FECHA_CARGA = pd.Timestamp("2026-12-16")
ESTACIONES_F4 = {f"EST-{n:03d}" for n in range(1, 41)}


def main():
    contrato = yaml.safe_load((AQUI / "contrato_datos_lecturas.yaml").read_text(encoding="utf-8"))
    l = pd.read_csv(F3, dtype=str)
    ts = pd.to_datetime(l["ts"], format="%Y-%m-%dT%H:%M:%S", errors="coerce")
    ts_cualquiera = ts.fillna(pd.to_datetime(l["ts"], format="%d/%m/%Y %H:%M", errors="coerce"))
    lluvia = pd.to_numeric(l["lluvia_mm"], errors="coerce")
    nivel = pd.to_numeric(l["nivel_m"], errors="coerce")
    temp = pd.to_numeric(l["temp_c"], errors="coerce")

    reglas = {   # (dimensión, severidad del contrato, cumple)
        "estacion_id: patrón EST-### y existe en F4": ("Integridad referencial", "critica",
                                                       l["estacion_id"].str.match(r"^EST-\d{3}$") & l["estacion_id"].isin(ESTACIONES_F4)),
        "clave única (estacion_id, ts)": ("Unicidad", "critica", ~l.duplicated(["estacion_id", "ts"])),
        "ts en ISO 8601": ("Validez de formato", "critica", ts.notna()),
        "ts no futura": ("Validez de rangos", "critica", ts_cualquiera.isna() | (ts_cualquiera <= FECHA_CARGA)),
        "ts múltiplo de 15 min": ("Validez de rangos", "critica",
                                  ts_cualquiera.isna() | ((ts_cualquiera.dt.minute % 15 == 0) & (ts_cualquiera.dt.second == 0))),
        "lluvia_mm obligatoria": ("Completitud", "critica", l["lluvia_mm"].notna()),
        "lluvia_mm numérica (punto decimal)": ("Validez de formato", "critica", l["lluvia_mm"].isna() | lluvia.notna()),
        "0 <= lluvia_mm <= 200": ("Validez de rangos", "critica", lluvia.isna() | lluvia.between(0, 200)),
        "0 <= nivel_m <= 15": ("Validez de rangos", "advertencia", nivel.isna() | nivel.between(0, 15)),
        "10 <= temp_c <= 45": ("Validez de rangos", "advertencia", temp.isna() | temp.between(10, 45)),
    }
    filas = [{"regla": r, "dimension": d, "severidad": s, "pct_validos": round(ok.mean() * 100, 2),
              "fallas": int((~ok).sum())} for r, (d, s, ok) in reglas.items()]
    tabla = pd.DataFrame(filas)
    criticas = pd.concat([ok for (_, s, ok) in reglas.values() if s == "critica"], axis=1).all(axis=1)

    por_dia = (pd.DataFrame({"dia": ts_cualquiera.dt.date, "valido": criticas}).dropna()
               .groupby("dia").agg(volumen=("valido", "size"), pct_validos=("valido", "mean")))
    por_dia = por_dia[por_dia["volumen"] > 100]          # descarta los días sueltos con fechas futuras
    por_dia["pct_validos"] = (por_dia["pct_validos"] * 100).round(2)
    por_dia["acepta"] = (por_dia["pct_validos"] >= 98) & por_dia["volumen"].between(3500, 4200)

    print(f"Contrato {contrato['dataset']} v{contrato['version']} · criterio: {contrato['calidad']['criterio_aceptacion_lote']}\n")
    print(tabla.to_string(index=False))
    print(f"\nLote completo: {criticas.mean() * 100:.2f} % de registros sin fallas críticas ({criticas.sum()} de {len(l)})")
    print(f"Volumen diario: {por_dia['volumen'].min()} a {por_dia['volumen'].max()} · % válidos por día: "
          f"{por_dia['pct_validos'].min()} a {por_dia['pct_validos'].max()}")
    print("Días que se retendrían:", por_dia[~por_dia["acepta"]].index.astype(str).tolist() or "ninguno")
    tabla.to_csv(AQUI / "verificacion_reglas.csv", index=False, encoding="utf-8")
    por_dia.to_csv(AQUI / "verificacion_por_dia.csv", encoding="utf-8")


if __name__ == "__main__":
    main()
