"""
Laboratorio No. 1 · Prueba de idempotencia (cuaderno pág. 11; hoja "L1 Idempotencia" del libro del equipo).

    Ejecución 1 · carga inicial
    Ejecución 2 · repetida con la MISMA marca de agua (se devuelve la marca de agua al valor que usó la ejecución 1)
    Ejecución 3 · tras 03_simular_cambios_incrementales.sql (10 órdenes nuevas + 25 cerradas = 35 filas)

Parte de cero: recarga F1 (script 02) y vacía las capas (script 04), ambos del curso.
Requisitos: PostgreSQL en marcha, API simulada en http://localhost:8000 y pipeline/.env configurado.

Uso (desde la raíz del repositorio):
    python laboratorios/lab1_pipeline/prueba_idempotencia.py
Variable opcional PSQL: ruta a psql.exe (por defecto C:/Users/<usuario>/pgsql_instalacion/pgsql/bin/psql.exe).
"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import make_url

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "pipeline"))
import etl_hidrodatos as etl   # noqa: E402

SQL_DIR = RAIZ / "recursos" / "02_base_de_datos"
EVID = Path(__file__).resolve().parent / "evidencias"
PSQL = os.environ.get("PSQL", str(Path.home() / "pgsql_instalacion" / "pgsql" / "bin" / "psql.exe"))


def psql(script):
    """Ejecuta un script SQL del curso con psql, desde su carpeta (02 usa una ruta relativa para \\copy)."""
    url = make_url(etl.PG_URL)
    env = dict(os.environ, PGPASSWORD=url.password or "", PGCLIENTENCODING="UTF8")
    r = subprocess.run([PSQL, "-h", url.host or "localhost", "-p", str(url.port or 5432), "-U", url.username,
                        "-d", url.database, "-v", "ON_ERROR_STOP=1", "-q", "-f", script],
                       cwd=SQL_DIR, env=env, capture_output=True, text=True, encoding="utf-8")
    if r.returncode != 0:
        raise RuntimeError(f"{script}: {r.stderr}")
    return r.stdout


def estado_destino():
    with etl.engine.begin() as cx:
        total, distintos = cx.execute(text("SELECT COUNT(*), COUNT(DISTINCT id_orden) FROM silver.ordenes_trabajo")).one()
        lect, lect_dist = cx.execute(text(
            "SELECT COUNT(*), COUNT(DISTINCT (estacion_id, ts)) FROM silver.lecturas")).one()
        gold_d = cx.execute(text("SELECT COUNT(*) FROM gold.disponibilidad_activos_diaria")).scalar()
        gold_l = cx.execute(text("SELECT COUNT(*) FROM gold.lluvia_subcuenca_diaria")).scalar()
        wm = dict(cx.execute(text("SELECT fuente, ultimo_valor FROM etl_control.watermark")).all())
    return {"total": total, "duplicados": total - distintos, "lecturas": lect, "dup_lecturas": lect - lect_dist,
            "gold_disponibilidad": gold_d, "gold_lluvia": gold_l, "wm": {k: str(v) for k, v in wm.items()}}


def fila(ejecucion, res, est, obs):
    so = res.get("silver_ordenes", {}) if isinstance(res.get("silver_ordenes"), dict) else {}
    return {"Ejecución": ejecucion, "Registros leídos": so.get("leidas", 0), "Insertados": so.get("insertadas", 0),
            "Actualizados": so.get("actualizadas", 0), "Total en silver.ordenes_trabajo": est["total"],
            "¿Duplicados?": "Sí" if est["duplicados"] else "No", "Observación": obs,
            "_lecturas_silver": est["lecturas"], "_gold_disponibilidad": est["gold_disponibilidad"],
            "_gold_lluvia": est["gold_lluvia"], "_marca_agua_ordenes": est["wm"]["ordenes_trabajo"],
            "_errores": res.get("errores")}


def main():
    EVID.mkdir(exist_ok=True)
    print("Preparando entorno: recarga de F1 (02) y reinicio de capas (04)...")
    psql("02_cargar_ordenes_trabajo.sql")
    psql("04_reiniciar_entorno.sql")
    filas, resumenes = [], {}

    # 1 · carga inicial
    r1 = etl.ejecutar_pipeline()
    e1 = estado_destino()
    filas.append(fila("1 · Carga inicial", r1, e1,
                      f"Marca de agua 1900-01-01 → {e1['wm']['ordenes_trabajo']}. Gold: {e1['gold_disponibilidad']} + "
                      f"{e1['gold_lluvia']} filas"))
    resumenes["ejecucion_1"] = r1

    # 2 · repetida con la misma marca de agua que usó la ejecución 1
    with etl.engine.begin() as cx:
        cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01'"))
    r2 = etl.ejecutar_pipeline()
    e2 = estado_destino()
    igual = (e2["total"], e2["lecturas"], e2["gold_disponibilidad"], e2["gold_lluvia"]) == \
            (e1["total"], e1["lecturas"], e1["gold_disponibilidad"], e1["gold_lluvia"])
    filas.append(fila("2 · Repetida (misma marca de agua)", r2, e2,
                      "Relee todo; el UPSERT no inserta ni modifica nada. Conteos de Silver y Gold "
                      + ("idénticos a la ejecución 1" if igual else "DISTINTOS a la ejecución 1")))
    resumenes["ejecucion_2"] = r2

    # 2b · repetición normal (marca de agua ya actualizada): no debe leer nada
    r2b = etl.ejecutar_pipeline()
    resumenes["ejecucion_2b_sin_cambios"] = r2b

    # 3 · tras simular cambios en F1
    psql("03_simular_cambios_incrementales.sql")
    r3 = etl.ejecutar_pipeline()
    e3 = estado_destino()
    filas.append(fila("3 · Con cambios simulados (35 filas)", r3, e3,
                      f"Solo lee lo modificado después de la marca de agua; nueva marca de agua "
                      f"{e3['wm']['ordenes_trabajo'][:19]}"))
    resumenes["ejecucion_3"] = r3

    tabla = pd.DataFrame(filas)
    tabla.to_csv(EVID / "prueba_idempotencia.csv", index=False, encoding="utf-8")
    (EVID / "prueba_idempotencia_detalle.json").write_text(
        json.dumps(resumenes, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    pd.set_option("display.width", 200, "display.max_colwidth", 60)
    print(tabla.drop(columns=[c for c in tabla.columns if c.startswith("_")]).to_string(index=False))
    print("\nEjecución 2b (repetición normal, marca de agua ya actualizada):",
          {k: v for k, v in r2b.items() if k in ("extraer_ordenes", "silver_ordenes", "extraer_api", "silver_lecturas")})
    print("Detalle técnico:", tabla[[c for c in tabla.columns if c.startswith("_")]].to_dict("records"))


if __name__ == "__main__":
    main()
