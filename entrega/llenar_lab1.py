"""
Llena las hojas "L1 Mapeo" y "L1 Idempotencia" del libro del equipo con los resultados del Laboratorio No. 1
(laboratorios/lab1_pipeline/evidencias/prueba_idempotencia.csv y simulacion_errores.json).

Uso:  python entrega/llenar_lab1.py
"""
import csv
import json
from pathlib import Path

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
EVID = AQUI.parent / "laboratorios" / "lab1_pipeline" / "evidencias"

# Una fila por objeto destino de Silver y Gold (filas 7 a 13; las filas 5 y 6 son los ejemplos de la plantilla)
MAPEO = [
    ("silver.ordenes_trabajo", "Silver", "bronze.ordenes_trabajo",
     "UPPER(TRIM()) en id_activo; estados: 10 formas de escribir -> ABIERTA, EN PROCESO, CERRADA; fecha_cierre nula "
     "si estado <> CERRADA; DISTINCT ON por id_orden", "id_orden",
     "Incremental por updated_at + UPSERT (solo actualiza si cambian los valores)"),
    ("silver.activos", "Silver", "bronze.activos_catalogo",
     "TRIM y mayúsculas en claves; nombre normalizado; 22 variantes de tipo -> 8 tipos; fecha_instalacion "
     "dd/mm/aaaa -> ISO 8601; se eliminan 60 duplicados", "id_activo",
     "Reemplazo completo en una transacción, solo si F2 llegó en la ejecución"),
    ("silver.lecturas", "Silver", "bronze.lecturas_api",
     "lluvia_mm con coma decimal -> número; ts dd/mm/aaaa h:mm -> ISO 8601; 'None' -> nulo; se descarta la fecha "
     "no interpretable; se eliminan 250 duplicados", "estacion_id + ts",
     "Incremental por ts (ventana marca de agua, ahora] + UPSERT"),
    ("silver.estaciones", "Silver", "bronze.estaciones",
     "TRIM; activa 0/1 -> booleano; geometría Point en EPSG:32617", "estacion_id", "UPSERT"),
    ("silver.subcuencas", "Silver", "bronze.subcuencas",
     "id_subcuen -> id_subcuenca; ST_Transform 4326 -> 32617; ST_MakeValid + ST_Multi (repara SC-07); area_km2",
     "id_subcuenca", "UPSERT"),
    ("gold.disponibilidad_activos_diaria", "Gold",
     "silver.ordenes_trabajo, silver.activos, silver.estaciones, silver.subcuencas",
     "Órdenes abiertas y cerradas por día y activo; horas fuera de servicio (correctivos); id_subcuenca: activo -> "
     "estación (ubicacion_id) -> subcuenca con ST_Within", "fecha + id_activo", "Reemplazo por rango de fechas"),
    ("gold.lluvia_subcuenca_diaria", "Gold", "silver.lecturas, silver.estaciones, silver.subcuencas",
     "Unión espacial estación-subcuenca (ST_Within); lluvia acumulada diaria (promedio por estación), nivel máximo, "
     "n.º de estaciones y geometría", "fecha + id_subcuenca", "Reemplazo por rango de fechas"),
]


def main():
    valores = {}
    for i, fila in enumerate(MAPEO):
        for col, v in zip("ABCDEF", fila):
            valores[f"{col}{7 + i}"] = v
    print("L1 Mapeo:", escribir("L1 Mapeo", valores))

    with open(EVID / "prueba_idempotencia.csv", encoding="utf-8") as f:
        idem = list(csv.DictReader(f))
    sim = json.loads((EVID / "simulacion_errores.json").read_text(encoding="utf-8"))
    valores = {}
    for i, r in enumerate(idem):
        fila = 5 + i
        valores.update({
            f"B{fila}": int(r["Registros leídos"]), f"C{fila}": int(r["Insertados"]),
            f"D{fila}": int(r["Actualizados"]), f"E{fila}": int(r["Total en silver.ordenes_trabajo"]),
            f"F{fila}": r["¿Duplicados?"], f"G{fila}": r["Observación"],
        })
    for k, fila in zip(("1", "2", "3", "4"), (11, 12, 13, 14)):
        s = sim[k]
        if k != "1":   # la fila 11 ya trae el comportamiento esperado en la plantilla
            valores[f"C{fila}"] = s["Comportamiento esperado"]
        valores[f"D{fila}"] = s["Comportamiento observado"]
        valores[f"E{fila}"] = s["Ajuste realizado"]
    print("L1 Idempotencia:", escribir("L1 Idempotencia", valores))


if __name__ == "__main__":
    main()
