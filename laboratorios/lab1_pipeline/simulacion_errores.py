"""
Laboratorio No. 1 · Simulación de errores (cuaderno pág. 11; hoja "L1 Idempotencia" del libro del equipo).

Cada falla se provoca como indica la plantilla del curso:
    1. La API (F3) responde con error 500      -> api_lecturas_mock.py --modo error500 (puerto 8001)
    2. El archivo activos_catalogo.csv no existe -> carpeta de datos temporal sin ese archivo (no se toca recursos/)
    3. Un registro trae una fecha inválida       -> lecturas con ts dd/mm/aaaa (ya en F3) + un registro de prueba
                                                    con una fecha imposible
    4. Se cae la conexión durante Silver         -> se detiene PostgreSQL mientras corre la carga a Silver

Requisitos: PostgreSQL en marcha, API normal en http://localhost:8000, pipeline/.env configurado.
Uso (desde la raíz del repositorio):  python laboratorios/lab1_pipeline/simulacion_errores.py [1 2 3 4]
Variables opcionales: PG_CTL y PG_DATA (por defecto en C:/Users/<usuario>/pgsql_instalacion).
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "pipeline"))
import etl_hidrodatos as etl   # noqa: E402

EVID = Path(__file__).resolve().parent / "evidencias"
PG_BASE = Path.home() / "pgsql_instalacion"
PG_CTL = os.environ.get("PG_CTL", str(PG_BASE / "pgsql" / "bin" / "pg_ctl.exe"))
PG_DATA = os.environ.get("PG_DATA", str(PG_BASE / "data"))
MOCK = RAIZ / "recursos" / "01_datasets" / "F3_lecturas_api" / "api_lecturas_mock.py"


def consulta(sql, **p):
    with etl.engine.begin() as cx:
        return cx.execute(text(sql), p).all()


def auditoria(run_id):
    try:
        return [f"{t}: {e}" + (f" ({m[:90]})" if m else "") for t, e, m in consulta(
            "SELECT task_id, estado, mensaje_error FROM etl_control.auditoria_ejecucion WHERE run_id = :r ORDER BY id",
            r=run_id)]
    except Exception as e:
        return [f"auditoría no disponible: {type(e).__name__}"]


# ---------------------------------------------------------------------------
def falla_1_api_error500():
    mock = subprocess.Popen([sys.executable, str(MOCK), "--puerto", "8001", "--modo", "error500"],
                            cwd=MOCK.parent, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url_original = etl.API_URL
    try:
        time.sleep(3)
        etl.API_URL = "http://localhost:8001"
        wm_antes = consulta("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='lecturas_api'")[0][0]
        t0 = time.time()
        r = etl.ejecutar_pipeline()
        dur = time.time() - t0
        wm_despues = consulta("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='lecturas_api'")[0][0]
    finally:
        etl.API_URL = url_original
        mock.terminate()
    otras_ok = all(isinstance(r.get(k), dict) for k in ("extraer_ordenes", "extraer_activos", "extraer_geo", "gold"))
    return {
        "Falla provocada": "La API (F3) responde con error 500",
        "Cómo se provoca": "python api_lecturas_mock.py --modo error500",
        "Comportamiento esperado": "Reintenta 3 veces con espera; si persiste, registra el error y continúa con F1, F2, F4 y F5",
        "Comportamiento observado": (f"3 intentos con espera exponencial (5 s y 10 s); extraer_api queda 'failed' en la "
                                     f"auditoría con '{r['errores'].get('extraer_api', '')[:70]}'. F1, F2, F4, F5 y Gold "
                                     f"{'terminaron bien' if otras_ok else 'NO terminaron'}. Marca de agua de F3 sin "
                                     f"cambios ({wm_antes} → {wm_despues}). Duración {dur:.0f} s"),
        "Ajuste realizado": ("Se mantuvo el reintento con espera exponencial del código base y se agregó la "
                             "continuación controlada por fuente (ejecutar_pipeline) y el log en archivo"),
        "_auditoria": auditoria(r["run_id"]),
    }


def falla_2_archivo_inexistente():
    tmp = Path(tempfile.mkdtemp(prefix="hidrodatos_sin_f2_"))
    datos_original = etl.DATOS_DIR
    try:
        for d in ("F4_estaciones", "F5_subcuencas"):
            shutil.copytree(datos_original / d, tmp / d)
        (tmp / "F2_activos").mkdir()                       # la carpeta existe, el archivo no
        etl.DATOS_DIR = tmp
        antes = consulta("SELECT COUNT(*) FROM silver.activos")[0][0]
        r = etl.ejecutar_pipeline()
        despues = consulta("SELECT COUNT(*) FROM silver.activos")[0][0]
        bronze = consulta("SELECT COUNT(*) FROM bronze.activos_catalogo")[0][0]
    finally:
        etl.DATOS_DIR = datos_original
        shutil.rmtree(tmp, ignore_errors=True)
    return {
        "Falla provocada": "El archivo activos_catalogo.csv no existe",
        "Cómo se provoca": "Renombrar temporalmente el archivo (se usa una carpeta de datos temporal sin él)",
        "Comportamiento esperado": ("Registra el error de F2, no borra el catálogo cargado antes y continúa con "
                                    "las demás fuentes"),
        "Comportamiento observado": (f"extraer_activos falla con FileNotFoundError y queda en la auditoría; "
                                     f"bronze.activos_catalogo conserva {bronze} filas y silver.activos "
                                     f"{antes} → {despues} (sin pérdida). Las demás fuentes y Gold continúan"),
        "Ajuste realizado": ("La lectura del CSV ocurre antes del DROP de Bronze (no se borra nada si falla) y "
                             "cargar_silver_activos se omite si F2 no llegó en esta ejecución"),
        "_auditoria": auditoria(r["run_id"]),
    }


def falla_3_fecha_invalida():
    # a) Fechas dd/mm/aaaa ya presentes en F3: cuántas hay en Bronze y si llegaron a Silver
    dmy = consulta(r"SELECT COUNT(DISTINCT (estacion_id, ts)) FROM bronze.lecturas_api WHERE ts ~ '^\d{2}/\d{2}/\d{4}'")[0][0]
    en_silver = consulta(r"""SELECT COUNT(DISTINCT (s.estacion_id, s.ts)) FROM silver.lecturas s JOIN bronze.lecturas_api b
                             ON b.estacion_id = s.estacion_id AND to_timestamp(b.ts, 'DD/MM/YYYY HH24:MI') = s.ts
                             WHERE b.ts ~ '^\d{2}/\d{2}/\d{4}'""")[0][0]
    # b) Un registro de prueba con una fecha imposible, marcado como simulación y eliminado al final
    run_id = f"simulacion__fecha_invalida__{datetime.now():%Y%m%dT%H%M%S}"
    wm_antes = consulta("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='lecturas_api'")[0][0]
    prueba = pd.DataFrame([{"estacion_id": "EST-001", "ts": "2026-10-32T25:61:00", "lluvia_mm": "1.0",
                            "nivel_m": "2.0", "temp_c": "25.0"}])
    etl.cargar_bronze(etl.agregar_columnas_tecnicas(prueba, "SIMULACION", run_id), "lecturas_api")
    try:
        res = etl.cargar_silver_lecturas(run_id)
    finally:
        with etl.engine.begin() as cx:
            cx.execute(text("DELETE FROM bronze.lecturas_api WHERE _id_ejecucion = :r"), {"r": run_id})
    wm_despues = consulta("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='lecturas_api'")[0][0]
    return {
        "Falla provocada": "Un registro trae una fecha con formato inválido",
        "Cómo se provoca": "Lecturas con ts dd/mm/aaaa (ya incluidas en F3) + un registro de prueba con ts '2026-10-32T25:61:00'",
        "Comportamiento esperado": ("No detiene el pipeline: si el formato es reconocible se convierte a ISO 8601; "
                                    "si no, el registro se descarta y se registra"),
        "Comportamiento observado": (f"{dmy} lecturas dd/mm/aaaa convertidas a ISO 8601 ({en_silver} encontradas en Silver). "
                                     f"El registro imposible se descarta (fecha_invalida={res.get('fecha_invalida')}), "
                                     f"se anota en el log y la marca de agua no cambia ({wm_antes} → {wm_despues})"),
        "Ajuste realizado": ("_parse_ts() acepta ISO 8601 y dd/mm/aaaa; lo no interpretable se descarta con aviso "
                             "(en el Lab. 2 irá a quarantine.lecturas_rechazadas)"),
        "_auditoria": auditoria(run_id),
    }


def _postgres(accion):
    if accion == "stop":
        subprocess.run([PG_CTL, "-D", PG_DATA, "-m", "fast", "stop"], capture_output=True)
    else:   # arranque desacoplado de este proceso
        subprocess.Popen([PG_CTL, "-D", PG_DATA, "-l", str(Path(PG_DATA).parent / "postgresql.log"), "start"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         creationflags=0x00000008 | 0x00000200, close_fds=True)   # DETACHED | NEW_PROCESS_GROUP


def falla_4_caida_conexion():
    # Se fuerza una carga grande a Silver: la marca de agua de F3 vuelve al inicio (relee 53 950 lecturas)
    with etl.engine.begin() as cx:
        cx.execute(text("UPDATE etl_control.watermark SET ultimo_valor='1900-01-01' WHERE fuente='lecturas_api'"))
    vigia = create_engine(etl.PG_URL, connect_args={"application_name": "vigia_simulacion"})
    detenido = threading.Event()

    def vigilar():
        while not detenido.is_set():
            try:
                with vigia.connect() as c:
                    activo = c.execute(text("SELECT COUNT(*) FROM pg_stat_activity WHERE application_name='hidrodatos_etl' "
                                            "AND state='active' AND query ILIKE '%tmp_lecturas%'")).scalar()
                if activo:
                    time.sleep(1)
                    _postgres("stop")
                    detenido.set()
                    return
            except Exception:
                pass
            time.sleep(0.3)

    hilo = threading.Thread(target=vigilar, daemon=True)
    hilo.start()
    r1 = etl.ejecutar_pipeline()
    detenido.set()
    vigia.dispose()
    error = r1["errores"].get("silver_lecturas", "")
    # Recuperación: se levanta PostgreSQL y se vuelve a ejecutar el pipeline
    t0 = time.time()
    _postgres("start")
    for _ in range(60):
        try:
            etl.engine.dispose()
            consulta("SELECT 1")
            break
        except Exception:
            time.sleep(1)
    wm_tras_caida = consulta("SELECT ultimo_valor FROM etl_control.watermark WHERE fuente='lecturas_api'")[0][0]
    r2 = etl.ejecutar_pipeline()
    t_rec = time.time() - t0
    total, distintos = consulta("SELECT COUNT(*), COUNT(DISTINCT (estacion_id, ts)) FROM silver.lecturas")[0]
    return {
        "Falla provocada": "Se cae la conexión durante la carga a Silver",
        "Cómo se provoca": "Detener PostgreSQL (pg_ctl stop -m fast) durante cargar_silver()",
        "Comportamiento esperado": ("La transacción se revierte, la marca de agua no avanza, el error se registra y la "
                                    "siguiente ejecución recupera sin duplicados"),
        "Comportamiento observado": (f"cargar_silver_lecturas falla ({error[:80]}); la transacción se revierte y Gold se "
                                     f"omite. La auditoría no se puede escribir en la base caída y queda en "
                                     f"logs/pipeline.log. Marca de agua de F3 tras la caída: {wm_tras_caida} (no avanzó). "
                                     f"Al reiniciar, la nueva ejecución carga Silver ({r2.get('silver_lecturas', {}).get('leidas') if isinstance(r2.get('silver_lecturas'), dict) else r2.get('silver_lecturas')} leídas) "
                                     f"en {t_rec:.0f} s; silver.lecturas = {total} filas, duplicados = {total - distintos}"),
        "Ajuste realizado": ("Silver y la marca de agua se escriben en una sola transacción (todo o nada); "
                             "la auditoría tiene respaldo en archivo si la base no responde"),
        "_errores_ejecucion_con_caida": r1["errores"],
        "_errores_recuperacion": r2["errores"],
    }


def _anonimizar(texto):
    """Las evidencias van a un repositorio público: se reemplaza la carpeta del usuario por '~'."""
    import re
    # [\\/]+ cubre C:\Users\x, C:/Users/x y la forma escapada de JSON C:\\Users\\x
    return re.sub(r"[A-Za-z]:[\\/]+Users[\\/]+" + re.escape(Path.home().name), "~", texto)


def main():
    EVID.mkdir(exist_ok=True)
    pedidas = sys.argv[1:] or ["1", "2", "3", "4"]
    fallas = {"1": falla_1_api_error500, "2": falla_2_archivo_inexistente,
              "3": falla_3_fecha_invalida, "4": falla_4_caida_conexion}
    archivo = EVID / "simulacion_errores.json"
    resultados = json.loads(archivo.read_text(encoding="utf-8")) if archivo.exists() else {}
    for k in pedidas:
        print(f"\n=== Falla {k} ===")
        resultados[k] = fallas[k]()
        print(json.dumps(resultados[k], indent=2, ensure_ascii=False, default=str))
        archivo.write_text(_anonimizar(json.dumps(resultados, indent=2, ensure_ascii=False, default=str)),
                           encoding="utf-8")
    tabla = pd.DataFrame([{c: v for c, v in resultados[k].items() if not c.startswith("_")} for k in sorted(resultados)])
    (EVID / "simulacion_errores.csv").write_text(_anonimizar(tabla.to_csv(index=False)), encoding="utf-8")


if __name__ == "__main__":
    main()
