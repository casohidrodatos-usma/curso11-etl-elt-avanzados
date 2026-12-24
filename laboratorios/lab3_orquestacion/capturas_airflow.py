"""
Laboratorio No. 3 · Capturas de la interfaz de Airflow (evidencia: ejecuciones exitosas y fallidas, reintentos,
linaje por Datasets). Usa Playwright con el Chrome instalado en Windows; inicia sesión con el usuario admin cuya
contraseña se lee de ~/airflow/admin_password.txt dentro de Ubuntu (no se muestra ni se guarda).

Uso (desde la raíz del repositorio, con Airflow corriendo):  python laboratorios/lab3_orquestacion/capturas_airflow.py
"""
import re
import subprocess
from pathlib import Path
from urllib.parse import quote

from playwright.sync_api import sync_playwright

BASE = "http://localhost:8080"
DAG = "hidrodatos_diario"
SALIDA = Path("\\\\?\\" + str(Path(__file__).resolve().parent / "evidencias" / "capturas"))  # \\?\ : ruta > 260

RUNS = {
    "corrida1": "scheduled__2026-12-23T10:00:00+00:00",
    "falla1": "manual__2026-12-24_corrida4_falla1_api",
    "falla2": "manual__2026-12-24_corrida5_falla2_esquema_csv",
    "falla3": "manual__2026-12-24_corrida7_falla3_negativos",
    "reproceso": "backfill__2026-10-20T05:00:00-05:00",
}


def url_run(run, **extra):
    return f"/dags/{DAG}/grid?dag_run_id={quote(run)}" + "".join(f"&{k}={v}" for k, v in extra.items())


# (archivo, ruta, acción: None | "sin_datasets" | "con_datasets" | "intento1", alto de la ventana)
CAPTURAS = [
    ("01_grid_ejecuciones.png", f"/dags/{DAG}/grid", None, 1000),
    ("02_grafo_corrida1_exitosa.png", url_run(RUNS["corrida1"], tab="graph"), "sin_datasets", 1000),
    ("03_falla1_api_intento1_fallido.png", url_run(RUNS["falla1"], task_id="extraer_api", tab="logs"), "intento1", 1000),
    ("04_falla1_api_intento2_exitoso.png", url_run(RUNS["falla1"], task_id="extraer_api", tab="logs"), None, 1000),
    ("05_falla2_esquema_csv_grafo.png", url_run(RUNS["falla2"], tab="graph"), "sin_datasets", 1000),
    ("06_falla2_esquema_csv_log.png", url_run(RUNS["falla2"], task_id="extraer_activos", tab="logs"), None, 1000),
    ("07_falla3_lote_retenido_grafo.png", url_run(RUNS["falla3"], tab="graph"), "sin_datasets", 1000),
    ("08_falla3_lote_retenido_log.png", url_run(RUNS["falla3"], task_id="validar_calidad", tab="logs"), None, 1000),
    ("09_reproceso_backfill_grafo.png", url_run(RUNS["reproceso"], tab="graph"), "sin_datasets", 1000),
    ("10_linaje_datasets_grafo.png", url_run(RUNS["corrida1"], tab="graph"), "con_datasets", (3500, 1400)),
    ("11_lista_ejecuciones.png", f"/dagrun/list/?_flt_3_dag_id={DAG}&_oc_DagRunModelView=execution_date"
                                 f"&_od_DagRunModelView=desc", None, 1000),
]


def clave_admin():
    r = subprocess.run(["wsl.exe", "-d", "Ubuntu-24.04", "--", "bash", "-c", "cat ~/airflow/admin_password.txt"],
                       capture_output=True, text=True, check=True)
    return r.stdout.strip()


def fijar_datasets(pagina, visibles):
    """Activa o desactiva el interruptor 'Show datasets' de la vista de grafo."""
    # la interfaz de Airflow está en un shadow DOM: se usan selectores de Playwright (no XPath)
    interruptor = pagina.get_by_text("Show datasets").locator("..").get_by_role("checkbox")
    try:
        if interruptor.is_checked() != visibles:
            interruptor.click(force=True)
            pagina.wait_for_timeout(2500)
    except Exception as e:   # si la versión de la interfaz cambia, la captura sale igual
        print("  (no se pudo cambiar 'Show datasets':", type(e).__name__, ")")


def main():
    SALIDA.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        navegador = p.chromium.launch(channel="chrome", headless=True)
        pagina = navegador.new_page(viewport={"width": 1600, "height": 1000}, locale="es-PA",
                                    timezone_id="America/Panama")
        pagina.goto(f"{BASE}/login/")
        pagina.fill("input#username", "admin")
        pagina.fill("input#password", clave_admin())
        pagina.click("input[type=submit]")
        pagina.wait_for_load_state("networkidle")
        for archivo, ruta, accion, alto in CAPTURAS:
            ancho, alto = alto if isinstance(alto, tuple) else (1600, alto)
            pagina.set_viewport_size({"width": ancho, "height": alto})
            pagina.goto(BASE + ruta)
            pagina.wait_for_load_state("networkidle")
            pagina.wait_for_timeout(3500)          # la grilla y el grafo se dibujan con JavaScript
            if accion in ("sin_datasets", "con_datasets"):
                fijar_datasets(pagina, accion == "con_datasets")
                if accion == "con_datasets":   # el grafo con Datasets es ancho: se arrastra el lienzo a la izquierda
                    pagina.mouse.move(1500, 650)
                    pagina.mouse.down()
                    pagina.mouse.move(640, 450, steps=20)
                    pagina.mouse.up()
                    pagina.wait_for_timeout(1500)
            elif accion == "intento1":
                pagina.locator("button", has_text=re.compile(r"^\s*1\s*$")).click()   # botón del intento 1
                pagina.wait_for_timeout(2500)
            (SALIDA / archivo).write_bytes(pagina.screenshot(full_page=False))
            print("captura:", archivo)
        navegador.close()


if __name__ == "__main__":
    main()
