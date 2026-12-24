"""
Llena la hoja "Bitácora" del libro del equipo (bitácora técnica del pipeline, cuaderno pág. 22) con las ejecuciones,
incidentes, cambios y decisiones de las tres sesiones. Fechas reales de trabajo, según el historial del repositorio.
La fila 5 es el ejemplo de la plantilla y no se toca. Tipos permitidos: Ejecución · Incidente · Cambio · Decisión.

Uso:  python entrega/llenar_bitacora.py
"""
from plantillas_xlsx import escribir

BITACORA = [
    # (fecha, sesión, tipo, descripción / hallazgo, acción tomada, responsable)
    ("16/12/2026", 1, "Decisión", "Repositorio del equipo en GitHub (organización casohidrodatos-usma); sin credenciales "
     "ni datos personales", ".gitignore excluye .env; variables documentadas en .env.ejemplo", "Equipo"),
    ("16/12/2026", 1, "Decisión", "F3 se extrae en la ventana (marca de agua, ahora]: las 12 lecturas con fecha 2027 no "
     "entran ni adelantan la marca", "Documentado en el mapeo de transformaciones (L1)", "Equipo"),
    ("16/12/2026", 1, "Cambio", "Estandarización: estados de F1 (10 variantes → 3) y tipos de F2 (22 → 8); SC-07 "
     "inválida reparada con ST_MakeValid", "Reglas en etl_hidrodatos.py y hoja L1 Mapeo", "Equipo"),
    ("16/12/2026", 1, "Ejecución", "Prueba de idempotencia de F1: 61 918 / 0 / 35 leídas (10 insertadas + 25 "
     "actualizadas), sin duplicados", "Evidencias en laboratorios/lab1_pipeline", "Equipo"),
    ("16/12/2026", 1, "Incidente", "Simulación de fecha inválida: un lote sin registros válidos hacía fallar la carga "
     "a Silver", "Corregido en el código; re-ejecución exitosa", "Equipo"),
    ("16/12/2026", 2, "Decisión", "Contrato de datos de F3: >= 98 % de registros válidos y 3 500-4 200 lecturas/día",
     "contrato_datos_lecturas.yaml (Act. 2.2)", "Equipo"),
    ("16/12/2026", 2, "Ejecución", "Lote de 53 950 lecturas: 748 a cuarentena (98,61 % válidos), 3 dimensiones en "
     "amarillo", "Decisión: Publicar con advertencia (reporte de calidad L2)", "Equipo"),
    ("16/12/2026", 2, "Incidente", "SC-07 reparada se solapaba con SC-08 y SC-11 (3,63 y 5,62 km²)",
     "Recorte con ST_Difference; 0 solapamientos", "Equipo"),
    ("16/12/2026", 2, "Cambio", "Reproceso de cuarentena: 40 lecturas con formato corregido (dd/mm → ISO, coma → "
     "punto)", "40 de 40 cargadas a Silver y marcadas reprocesado = TRUE", "Equipo"),
    ("24/12/2026", 3, "Decisión", "Orquestación con Apache Airflow 2.11 en WSL2 (Ubuntu); reintentos idempotentes y "
     "errores no recuperables sin reintento", "DAG del equipo, runbook y scripts de instalación", "Equipo"),
    ("24/12/2026", 3, "Incidente", "4 fallas simuladas: API caída, cambio de esquema del CSV, lote con 30 % negativas "
     "y corrida fuera del SLA", "Todas detectadas y alertadas; recuperación de < 1 a 10 min; SLA: 227 min de retraso",
     "Equipo"),
    ("24/12/2026", 3, "Incidente", "El backfill de la plantilla (-s 2026-11-20) no encuentra la corrida de las 05:00",
     "Runbook corregido: -s/-e 2026-11-20T05:00:00", "Equipo"),
]


def main():
    valores = {}
    for i, fila in enumerate(BITACORA):
        for col, v in zip("ABCDEF", fila):
            valores[f"{col}{6 + i}"] = v
    for fila in range(6 + len(BITACORA), 31):       # limpia filas sobrantes de versiones anteriores
        for col in "ABCDEF":
            valores[f"{col}{fila}"] = ""
    print("Bitácora:", escribir("Bitácora", valores))


if __name__ == "__main__":
    main()
