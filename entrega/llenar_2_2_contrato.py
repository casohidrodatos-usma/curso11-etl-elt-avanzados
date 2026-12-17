"""
Llena la hoja "2.2 Contrato" del libro del equipo a partir del contrato YAML del equipo
(actividades/sesion_2/actividad_2_2/contrato_datos_lecturas.yaml), para que ambos digan lo mismo.

Uso:  python entrega/llenar_2_2_contrato.py
"""
from pathlib import Path

import yaml

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
CONTRATO = AQUI.parent / "actividades" / "sesion_2" / "actividad_2_2" / "contrato_datos_lecturas.yaml"


def main():
    c = yaml.safe_load(CONTRATO.read_text(encoding="utf-8"))
    p, e, q, g = c["productor"], c["entrega"], c["calidad"], c["gestion_de_cambios"]
    valores = {
        "B6": f"{p['responsable']} · sistema: {p['sistema']} · contacto: {p['contacto']}",
        "B7": "; ".join(c["consumidores"]),
        "B8": e["frescura_sla"],
        "B9": e["volumen_esperado_por_lote"],
        "B10": q["criterio_aceptacion_lote"],
        "B11": q["accion_si_incumple"],
        "B12": f"{g['canal']}; aviso previo: {g['aviso_previo']}; {g['compatibilidad']}",
    }
    esquema = {f["campo"]: f for f in c["esquema"]}
    for fila, campo, descripcion in [(17, "ts", "Fecha y hora de la lectura (fin del intervalo de 15 min), hora local de Panamá"),
                                     (18, "lluvia_mm", "Lluvia acumulada en el intervalo de 15 minutos"),
                                     (19, "nivel_m", "Nivel del agua en la estación"),
                                     (20, "temp_c", "Temperatura del aire en la estación")]:
        f = esquema[campo]
        valores[f"B{fila}"] = f["tipo"]
        valores[f"C{fila}"] = "Sí" if f["obligatorio"] else "No"
        valores[f"D{fila}"] = f"{f['regla']} (severidad: {f['severidad']})"
        valores[f"E{fila}"] = descripcion
    print("2.2 Contrato:", escribir("2.2 Contrato", valores))


if __name__ == "__main__":
    main()
