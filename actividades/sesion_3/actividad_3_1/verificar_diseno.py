"""
Actividad 3.1 · Verifica el diseño del DAG (diseno_dag.yaml) contra el DAG de referencia del curso y contra
las duraciones reales registradas en etl_control.auditoria_ejecucion.

1. Lee de forma estática recursos/04_codigo_base/dags/hidrodatos_diario.py (no requiere Airflow) y comprueba
   que tareas, dependencias, schedule, catchup, owner y reintentos coinciden con el diseño.
2. Consulta la duración de cada tarea (y de las subtareas de cargar_silver) y la guarda en duraciones_medidas.csv.
3. Calcula la ruta crítica con los tiempos máximos del diseño y la compara con el SLA de frescura (06:00).

Uso (con el .env de pipeline/ configurado):  python actividades/sesion_3/actividad_3_1/verificar_diseno.py
"""
import os
import re
from pathlib import Path

import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

AQUI = Path(__file__).resolve().parent
REPO = AQUI.parents[2]
DAG_REF = REPO / "recursos" / "04_codigo_base" / "dags" / "hidrodatos_diario.py"

diseno = yaml.safe_load((AQUI / "diseno_dag.yaml").read_text(encoding="utf-8"))
codigo = DAG_REF.read_text(encoding="utf-8")
ok = True


def check(cond, msg):
    global ok
    ok &= bool(cond)
    print(("OK   " if cond else "FALLA"), msg)


# 1. Comparación con el DAG de referencia
tareas_ref = re.search(r"for f in \((.*?)\)\}", codigo, re.S).group(1)
tareas_ref = [t.strip() for t in tareas_ref.replace("\n", " ").split(",") if t.strip()]
check([t["task_id"] for t in diseno["tareas"]] == tareas_ref, f"8 tareas en el mismo orden: {tareas_ref}")
check(f'schedule="{diseno["schedule"]}"' in codigo, f'schedule "{diseno["schedule"]}"')
check(f'catchup={diseno["catchup"]}'.lower() in codigo.lower(), f'catchup={diseno["catchup"]}')
check(f'"owner": "{diseno["propietario"]}"' in codigo, f'owner {diseno["propietario"]}')
r = diseno["reintentos_por_defecto"]
check(f'"retries": {r["retries"]}' in codigo and f'minutes={r["retry_delay_min"]}' in codigo
      and '"retry_exponential_backoff": True' in codigo, "3 reintentos, 5 min, espera exponencial")
check('"on_failure_callback": alerta_falla' in codigo, "alerta ante falla (on_failure_callback)")
extr = re.search(r"extracciones = (.*)", codigo).group(1)
extr = re.findall(r'tareas\["(\w+)"\]', extr)
cadena = re.findall(r'tareas\["(\w+)"\]', re.search(r"extracciones >>(.*)", codigo).group(1))
dep_ref = {t: [] for t in tareas_ref}
dep_ref[cadena[0]] = extr
for a, b in zip(cadena, cadena[1:]):
    dep_ref[b] = [a]
for t in diseno["tareas"]:
    check(sorted(t["depende_de"]) == sorted(dep_ref[t["task_id"]]), f'{t["task_id"]} depende de {t["depende_de"] or "—"}')

# 2. Duraciones reales
load_dotenv(REPO / "pipeline" / ".env")
engine = create_engine(os.environ.get("PG_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/hidrodatos"))
with engine.connect() as cx:
    dur = pd.read_sql(text("""
        SELECT task_id, count(*) AS ejecuciones,
               round(max(extract(epoch FROM fin - inicio))::numeric, 1) AS duracion_max_s,
               max(filas_leidas) AS filas_leidas_max
        FROM etl_control.auditoria_ejecucion WHERE estado = 'success'
        GROUP BY task_id ORDER BY task_id"""), cx)
dur.to_csv(AQUI / "duraciones_medidas.csv", index=False)
print("\nDuraciones medidas (etl_control.auditoria_ejecucion):")
print(dur.to_string(index=False))
maximos = {t["task_id"]: t["tiempo_max_min"] for t in diseno["tareas"]}
medida = dict(zip(dur.task_id, dur.duracion_max_s))
medida["cargar_silver"] = medida.get("cargar_silver") or round(sum(v for k, v in medida.items() if k.startswith("cargar_silver_")), 1)
for t, m in maximos.items():
    if t in medida:
        check(medida[t] < m * 60, f"{t}: medida {medida[t]} s < tiempo máx. {m} min")

# 3. Ruta crítica frente al SLA de frescura
inicio_min = 5 * 60
ruta = max(maximos[e] for e in extr) + sum(maximos[t] for t in cadena)
check(inicio_min + ruta <= 6 * 60, f"ruta crítica {ruta} min: termina a las {(inicio_min + ruta)//60:02d}:{(inicio_min + ruta)%60:02d} (SLA 06:00)")
print("\nRESULTADO:", "diseño consistente" if ok else "revisar diferencias")
