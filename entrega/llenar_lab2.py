"""
Llena las hojas "L2 Matriz reglas", "L2 Validación geo" y "L2 Reporte calidad" del libro del equipo con las
evidencias del Laboratorio No. 2 (laboratorios/lab2_calidad/evidencias/). En el reporte solo se escriben total y
válidos: el %, la diferencia y el semáforo los calculan las fórmulas de la plantilla.

Uso:  python entrega/llenar_lab2.py
"""
import csv
import json
from pathlib import Path

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
EVID = AQUI.parent / "laboratorios" / "lab2_calidad" / "evidencias"


def leer(nombre):
    with open(EVID / nombre, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main():
    # --- Matriz: R01 y R02 son las filas de ejemplo (5 y 6); R03..R12 van en las filas 7..16
    matriz = {r["#"]: r for r in leer("matriz_reglas.csv")}
    valores = {"G5": int(matriz["R01"]["N.º fallas"]), "G6": int(matriz["R02"]["N.º fallas"])}
    for i, rid in enumerate([f"R{n:02d}" for n in range(3, 13)]):
        r, fila = matriz[rid], 7 + i
        valores.update({f"B{fila}": f"{r['Campo']} ({rid})", f"C{fila}": r["Tipo de validación"],
                        f"D{fila}": r["Criterio de aceptación"], f"E{fila}": r["Severidad"],
                        f"F{fila}": r["Acción si falla"], f"G{fila}": int(r["N.º fallas"]),
                        f"H{fila}": r["Implementada en"]})
    print("L2 Matriz reglas:", escribir("L2 Matriz reglas", valores))

    # --- Validaciones geoespaciales y zona de cuarentena
    geo = leer("validaciones_geo.csv")
    valores = {}
    for i, g in enumerate(geo):
        valores.update({f"B{5 + i}": g["Cómo se verifica"], f"C{5 + i}": int(g["Registros afectados"]),
                        f"D{5 + i}": g["Acción tomada"]})
    causas = leer("cuarentena_resumen.csv")
    reproceso = json.loads((EVID / "reproceso.json").read_text(encoding="utf-8"))
    total = sum(int(c["registros"]) for c in causas)
    valores["B12"] = (f"{total} lecturas en quarantine.lecturas_rechazadas (+ 10 advertencias en "
                      "quarantine.lecturas_advertencias y 6 registros en quarantine.geometrias_rechazadas)")
    valores["B13"] = "; ".join(f"{c['regla']} {c['criterio']}: {c['registros']}" for c in causas)
    valores["B14"] = (f"Cuando el productor corrige los datos, reprocesar_cuarentena() los vuelve a validar con las mismas "
                      f"reglas; los que pasan entran a Silver por UPSERT (sin tocar los válidos) y se marcan "
                      f"reprocesado = TRUE. Prueba: {reproceso['reprocesados']} de {reproceso['candidatos']} registros "
                      f"de formato (R07/R08) corregidos y cargados; silver.lecturas {reproceso['silver_lecturas_antes']} → "
                      f"{reproceso['silver_lecturas_despues']}.")
    print("L2 Validación geo:", escribir("L2 Validación geo", valores))

    # --- Reporte de calidad (filas 6-11 por dimensión; 12 = oportunidad en horas)
    rep = {r["dimension"]: r for r in leer("reporte_calidad.csv")}
    filas = {"Completitud": 6, "Unicidad": 7, "Validez de rangos": 8, "Validez de formato": 9,
             "Integridad referencial": 10, "Validez geoespacial": 11}
    run_id = json.loads((EVID / "resumen_lab2.json").read_text(encoding="utf-8"))["ejecucion"]["run_id"]
    valores = {"B3": run_id}
    for dim, fila in filas.items():
        r = rep[dim]
        valores.update({f"B{fila}": r["reglas"], f"C{fila}": int(float(r["total"])), f"D{fila}": int(float(r["validos"]))})
    valores["C12"] = float(rep["Oportunidad (frescura)"]["valor"])
    decision = rep["Completitud"]["decision"]
    valores["B20"] = (f"{decision}. Ninguna dimensión en rojo y 98,61 % de registros válidos (criterio del contrato: "
                      ">= 98 % y volumen de 3 500 a 4 200 lecturas/día; promedio 3 854). Unicidad (99,54 %), integridad "
                      "referencial (99,82 %) y validez geoespacial (98,08 %) quedan en amarillo y se documentan; los 748 "
                      "registros críticos están en cuarentena. Oportunidad: lote histórico reprocesado; se midió la "
                      "duración de la corrida.")
    print("L2 Reporte calidad:", escribir("L2 Reporte calidad", valores))


if __name__ == "__main__":
    main()
