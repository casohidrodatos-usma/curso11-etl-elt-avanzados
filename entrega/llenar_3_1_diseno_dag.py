"""
Llena la hoja "3.1 Diseño DAG" del libro del equipo a partir del diseño del equipo
(actividades/sesion_3/actividad_3_1/diseno_dag.yaml), para que cuaderno, repo y libro digan lo mismo.
La fila 1 (extraer_ordenes) ya viene como ejemplo en la plantilla; se llenan las filas 2 a 8.

Uso:  python entrega/llenar_3_1_diseno_dag.py
"""
from pathlib import Path

import yaml

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
DISENO = AQUI.parent / "actividades" / "sesion_3" / "actividad_3_1" / "diseno_dag.yaml"


def main():
    d = yaml.safe_load(DISENO.read_text(encoding="utf-8"))
    valores = {}
    for t in d["tareas"]:
        if t["n"] == 1:
            continue
        fila = 4 + t["n"]
        valores[f"B{fila}"] = t["task_id"]
        valores[f"C{fila}"] = ", ".join(t["depende_de"]) if t["depende_de"] else "— (en paralelo)"
        valores[f"D{fila}"] = t["operador"]
        valores[f"E{fila}"] = t["reintentos"]
        valores[f"F{fila}"] = f'{t["tiempo_max_min"]} min'
    print("3.1 Diseño DAG:", escribir("3.1 Diseño DAG", valores))


if __name__ == "__main__":
    main()
