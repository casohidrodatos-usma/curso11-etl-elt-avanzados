"""
Laboratorio No. 2 · Validación y calidad de datos en el pipeline (cuaderno págs. 14-16).

Parte de cero (scripts 02 y 04 del curso + vaciado de las tablas de calidad), ejecuta el pipeline con la validación
entre Bronze y Silver y genera las evidencias de la diapositiva 11 en evidencias/:
    matriz_reglas.csv            reglas con severidad y n.º de fallas en el lote
    cuarentena_resumen.csv       quarantine.resumen_rechazos (regla, registros) + muestra de registros
    validaciones_geo.csv         las 5 validaciones geoespaciales de la pág. 15
    reporte_calidad.csv          indicadores por dimensión, semáforo y decisión sobre el lote
    reproceso.json               reproceso de registros en cuarentena tras la corrección de formato
    resumen_lab2.json            salida completa de la ejecución

Requisitos: PostgreSQL en marcha, API simulada en http://localhost:8000 y pipeline/.env configurado.
Uso (desde la raíz del repositorio):  python laboratorios/lab2_calidad/ejecutar_lab2.py
"""
import json
import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import text

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "pipeline"))
sys.path.insert(0, str(RAIZ / "laboratorios" / "lab1_pipeline"))
import etl_hidrodatos as etl            # noqa: E402
import validaciones_calidad as vc       # noqa: E402
from prueba_idempotencia import psql    # noqa: E402

EVID = Path(__file__).resolve().parent / "evidencias"


def q(sql, **p):
    with etl.engine.begin() as cx:
        return pd.read_sql(text(sql), cx, params=p)


def main():
    EVID.mkdir(exist_ok=True)
    print("Preparando entorno: F1 (02), capas (04) y tablas de calidad...")
    psql("02_cargar_ordenes_trabajo.sql")
    psql("04_reiniciar_entorno.sql")
    etl.asegurar_objetos_calidad()
    with etl.engine.begin() as cx:
        cx.execute(text("TRUNCATE quarantine.lecturas_advertencias, quarantine.geometrias_rechazadas, "
                        "etl_control.metricas_calidad, etl_control.reporte_calidad, silver.stg_lecturas_validas"))

    r = etl.ejecutar_pipeline()
    run_id = r["run_id"]

    # --- Matriz de reglas con n.º de fallas
    fallas = dict(r["validar_calidad"]["fallas_por_regla"])
    geo = q("SELECT regla, COUNT(DISTINCT id_objeto) AS n FROM quarantine.geometrias_rechazadas "
            "WHERE _id_ejecucion = :r AND motivo NOT LIKE 'Solapamiento%' GROUP BY regla", r=run_id)
    fallas.update(dict(zip(geo["regla"], geo["n"])))
    # R02 (geometría válida y CRS 32617): subcuencas que en el origen no cumplen alguna de las dos condiciones
    fallas["R02"] = int(q("SELECT COUNT(*) AS n FROM bronze.subcuencas WHERE ST_SRID(geometry) <> 32617 "
                          "OR NOT ST_IsValid(geometry)")["n"].iloc[0])
    implementada = {rid: "validaciones_calidad.py (Pandera)" for rid in vc.REGLAS_LECTURAS}
    implementada.update({"R02": "cargar_silver_geo() · ST_MakeValid", "R11": "cargar_silver_geo()",
                         "R12": "cargar_silver_geo() · ST_Within"})
    accion = {"Crítica": "Cuarentena", "Advertencia": "Pasa a Silver y se registra"}
    accion_geo = {"R02": "ST_MakeValid(); si falla, cuarentena; recorte de solapamientos",
                  "R11": "Sin geometría en Silver + cuarentena geo", "R12": "Pasa a Silver y se registra"}
    matriz = pd.DataFrame([{"#": rid, "Campo": c, "Tipo de validación": t, "Criterio de aceptación": crit,
                            "Severidad": sev, "Acción si falla": accion_geo.get(rid, accion[sev]),
                            "N.º fallas": int(fallas.get(rid, 0)), "Implementada en": implementada[rid]}
                           for rid, (c, _, t, crit, sev) in vc.REGLAS.items()])
    matriz.to_csv(EVID / "matriz_reglas.csv", index=False, encoding="utf-8")

    # --- Cuarentena
    resumen = q("SELECT regla, registros FROM quarantine.resumen_rechazos WHERE _id_ejecucion = :r ORDER BY 2 DESC",
                r=run_id)
    resumen["criterio"] = resumen["regla"].map(lambda x: vc.REGLAS[x][3])
    resumen.to_csv(EVID / "cuarentena_resumen.csv", index=False, encoding="utf-8")
    muestra = q("""(SELECT DISTINCT ON (regla) id, regla, motivo, registro_original::text AS registro_original,
                           _id_ejecucion, fecha::text AS fecha, reprocesado
                    FROM quarantine.lecturas_rechazadas WHERE _id_ejecucion = :r ORDER BY regla, id)""", r=run_id)
    muestra.to_csv(EVID / "cuarentena_muestra.csv", index=False, encoding="utf-8")
    advert = q("SELECT regla, COUNT(*) AS registros FROM quarantine.lecturas_advertencias WHERE _id_ejecucion = :r "
               "GROUP BY 1", r=run_id)

    # --- Validaciones geoespaciales (pág. 15)
    g = r["silver_geo"]
    solapes = "; ".join(f"{a}–{b} {k} km²" for a, b, k in g["solapes_antes"]) or "ninguno"
    geo_tabla = pd.DataFrame([
        {"Validación": "Validez de la geometría", "Cómo se verifica": "ST_IsValid / ST_IsValidReason sobre Bronze (F4 y F5)",
         "Registros afectados": len(g["f5_invalidas"]),
         "Acción tomada": f"{', '.join(g['f5_invalidas'])} (autointersección) corregida con ST_MakeValid; "
                          f"inválidas después: {g['f5_aun_invalidas']}"},
        {"Validación": "CRS esperado (EPSG:32617)", "Cómo se verifica": "ST_SRID de cada capa en Bronze",
         "Registros afectados": 12 if 4326 in g["crs_origen"]["F5"] else 0,
         "Acción tomada": f"F4 en {g['crs_origen']['F4']}; F5 en {g['crs_origen']['F5']} reproyectada con ST_Transform a 32617"},
        {"Validación": "Dentro del área de la cuenca", "Cómo se verifica": "ST_Within(estación, subcuenca) en Silver",
         "Registros afectados": len(g["f4_fuera_de_cuenca"]),
         "Acción tomada": f"{', '.join(g['f4_fuera_de_cuenca'])}: advertencia (pasa y se registra; no aporta a ninguna subcuenca)"},
        {"Validación": "Solapamientos entre subcuencas", "Cómo se verifica": "ST_Intersection entre pares con área > 1 m²",
         "Registros afectados": len(g["solapes_antes"]),
         "Acción tomada": f"{solapes}: se recorta la subcuenca reparada (ST_Difference); quedan {g['solapes_despues']}"},
        {"Validación": "Coordenadas nulas o en (0,0)", "Cómo se verifica": "geometría nula/vacía o ST_X = 0 y ST_Y = 0",
         "Registros afectados": len(g["f4_sin_coordenadas"]),
         "Acción tomada": f"{', '.join(g['f4_sin_coordenadas'])}: sin geometría en Silver + cuarentena geo"},
    ])
    geo_tabla.to_csv(EVID / "validaciones_geo.csv", index=False, encoding="utf-8")

    # --- Reporte de calidad
    reporte = q("SELECT dimension, reglas, total, validos, valor, umbral, estado, decision FROM etl_control.reporte_calidad "
                "WHERE run_id = :r", r=run_id)
    orden = ["Completitud", "Unicidad", "Validez de rangos", "Validez de formato", "Integridad referencial",
             "Validez geoespacial", "Oportunidad (frescura)"]
    reporte = reporte.set_index("dimension").loc[orden].reset_index()
    reporte.to_csv(EVID / "reporte_calidad.csv", index=False, encoding="utf-8")
    nota_geo = q("SELECT nota FROM etl_control.metricas_calidad WHERE run_id = :r AND dimension = 'Validez geoespacial'",
                 r=run_id)["nota"].iloc[0]

    # --- Reproceso de cuarentena: corrección de formato (R07/R08) y nueva validación
    antes = q("SELECT COUNT(*) AS n FROM silver.lecturas")["n"].iloc[0]
    rep = etl.reprocesar_cuarentena(etl.corregir_formatos, reglas=["R07", "R08"])
    despues = q("SELECT COUNT(*) AS n FROM silver.lecturas")["n"].iloc[0]
    gold = etl.construir_gold(run_id=rep["run_id"]) if rep["reprocesados"] else None
    rep.update({"silver_lecturas_antes": int(antes), "silver_lecturas_despues": int(despues), "gold_reconstruido": gold})
    (EVID / "reproceso.json").write_text(json.dumps(rep, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    (EVID / "resumen_lab2.json").write_text(json.dumps(
        {"ejecucion": r, "advertencias": advert.to_dict("records"), "nota_geo": nota_geo, "reproceso": rep},
        indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    pd.set_option("display.width", 220, "display.max_colwidth", 70)
    print("\n== Matriz de reglas\n", matriz[["#", "Campo", "Severidad", "N.º fallas"]].to_string(index=False))
    print("\n== Cuarentena (quarantine.resumen_rechazos)\n", resumen.to_string(index=False))
    print("   Advertencias:", advert.to_dict("records"))
    print("\n== Validaciones geoespaciales\n", geo_tabla[["Validación", "Registros afectados"]].to_string(index=False))
    print("   ", nota_geo)
    print("\n== Reporte de calidad\n", reporte.drop(columns=["decision"]).to_string(index=False))
    print("   Decisión:", reporte["decision"].iloc[0], "| criterio contrato:", r["reporte_calidad"])
    print("\n== Reproceso\n", rep)
    print("\nGold:", r.get("gold"), "| errores:", r["errores"])


if __name__ == "__main__":
    main()
