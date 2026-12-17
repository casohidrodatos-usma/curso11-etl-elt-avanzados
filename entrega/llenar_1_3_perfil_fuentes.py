"""
Llena la hoja "1.3 Perfil fuentes" del libro del equipo con los resultados del perfilado
(actividades/sesion_1/actividad_1_3/perfil_fuentes.json).

Uso:  python entrega/llenar_1_3_perfil_fuentes.py
"""
import json
from pathlib import Path

from plantillas_xlsx import escribir

AQUI = Path(__file__).resolve().parent
PERFIL = AQUI.parent / "actividades" / "sesion_1" / "actividad_1_3" / "perfil_fuentes.json"


def main():
    d = json.loads(PERFIL.read_text(encoding="utf-8"))
    f1, f2, f3, f4, f5 = (d[k] for k in ("F1", "F2", "F3", "F4", "F5"))
    n_estados = len(f1["estados"])
    n_tipos = len(f2["tipos"])
    fuera = ", ".join(e for e, _ in f4["fuera_de_subcuencas"])
    en_cero = ", ".join(f4["puntos_en_0_0"])
    sin_cat = ", ".join("%s (%d lecturas)" % kv for kv in f3["estaciones_sin_catalogo"].items())

    valores = {
        # F1 Órdenes
        "B5": f1["filas"], "C5": "id_orden", "D5": f1["max_%_nulos"], "E5": f1["duplicados_clave"],
        "G5": "Incremental por marca de agua (updated_at) + UPSERT por id_orden",
        "H5": "bronze.ordenes_trabajo",
        "I5": ("Nulos: fecha_cierre %d, costo %d. Estado escrito de %d formas (CERRADA/Cerrada/CERRADO/en_proceso...). "
               "%d órdenes cerradas sin fecha_cierre; %d cierres antes de la apertura; %d costos negativos."
               % (f1["nulos_por_columna"]["fecha_cierre"], f1["nulos_por_columna"]["costo"], n_estados,
                  f1["cerradas_sin_fecha_cierre"], f1["cierre_antes_de_apertura"], f1["costo_negativo"])),
        # F2 Activos
        "B6": f2["filas"], "C6": "id_activo", "D6": f2["max_%_nulos"], "E6": f2["duplicados_clave"],
        "G6": "Completa (reemplazo total semanal)", "H6": "bronze.activos_catalogo",
        "I6": ("%d activos únicos; %d filas idénticas. Tipo de activo en %d variantes (mayúsculas, sin tildes, "
               "sinónimos; %d con espacios al final). %d fecha_instalacion en dd/mm/aaaa (no ISO 8601). "
               "La v2 renombra id_activo->codigo_activo y tipo->tipo_activo: validar columnas antes de cargar."
               % (f2["activos_unicos"], f2["filas_identicas"], f2["tipos_en_bruto"], f2["tipos_con_espacios"],
                  f2["fecha_instalacion_no_iso"])),
        # F3 Lecturas
        "B7": f3["filas"], "C7": "estacion_id + ts", "D7": f3["max_%_nulos"], "E7": f3["duplicados_clave"],
        "G7": "Incremental por marca de agua (ts, parámetro ?desde=)", "H7": "bronze.lecturas_api",
        "I7": ("%d lluvias nulas; %d negativas y %d > 200 mm (máx. %g). Temperatura entre %g y %g °C. "
               "%d lecturas con fecha futura (2027). Estación sin catálogo en F4: %s. Formato: %d lluvia_mm con "
               "coma decimal (la columna llega como texto) y %d ts en dd/mm/aaaa h:mm (no ISO 8601)."
               % (f3["nulos_por_columna"]["lluvia_mm"], f3["lluvia_negativa"], f3["lluvia_>200"],
                  f3["lluvia_min_max"][1], f3["temp_min_max"][0], f3["temp_min_max"][1],
                  f3["ts_futuras_vs_2026-12-16"], sin_cat, sum(f3["lluvia_coma_decimal"].values()),
                  f3["ts_no_iso"])),
        # F4 Estaciones
        "B8": f4["filas"], "C8": "estacion_id", "D8": f4["max_%_nulos"], "E8": f4["duplicados_clave"],
        "F8": "EPSG:32617 · 0 inválidas",
        "G8": "Completa (reemplazo mensual)", "H8": "bronze.estaciones",
        "I8": ("Geometrías válidas pero con errores de ubicación: %s en (0,0) y %s fuera de todas las subcuencas "
               "(verificado reproyectando y cruzando con F5). Excluir o enviar a cuarentena antes del cruce espacial."
               % (en_cero, fuera)),
        # F5 Subcuencas
        "B9": f5["filas"], "C9": "id_subcuenca (id_subcuen en el .dbf)", "D9": f5["max_%_nulos"],
        "E9": f5["duplicados_clave"],
        "F9": "EPSG:4326 · %d inválida (%s)" % (f5["geometrias_invalidas"], ", ".join(f5["detalle_invalidas"])),
        "G9": "Completa (reemplazo anual)", "H9": "bronze.subcuencas",
        "I9": ("CRS distinto a F4: reproyectar a EPSG:32617 en Silver. SC-07 con autointersección: reparar con "
               "make_valid. El Shapefile trunca los nombres de campo a 10 caracteres."),
    }
    print("Actualizado:", escribir("1.3 Perfil fuentes", valores))


if __name__ == "__main__":
    main()
