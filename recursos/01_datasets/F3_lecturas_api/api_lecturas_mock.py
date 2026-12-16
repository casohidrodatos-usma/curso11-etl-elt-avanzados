"""
API REST simulada de lecturas hidrometeorológicas · Caso HidroDatos (Curso 11)
Solo usa la biblioteca estándar de Python 3.8+.

Iniciar (desde esta carpeta):
    python api_lecturas_mock.py                    # modo normal, puerto 8000
    python api_lecturas_mock.py --modo intermitente --puerto 8001

Endpoints (todos responden JSON):
    GET /salud
    GET /estaciones
    GET /lecturas?desde=2026-10-20T00:00:00&hasta=2026-10-21T00:00:00&pagina=1&limite=5000
    GET /estaciones/EST-014/lecturas?desde=2026-10-20T00:00:00

    desde   : devuelve lecturas con ts > desde (marca de agua). Opcional.
    hasta   : devuelve lecturas con ts <= hasta. Opcional.
    pagina  : número de página (desde 1). Por defecto 1.
    limite  : registros por página (máx. 10000). Por defecto 5000.

Modos para simular fallas (Laboratorios No. 1 y No. 3):
    normal        responde con los datos tal como están (con sus errores de calidad sembrados)
    error500      todas las consultas de datos responden HTTP 500
    intermitente  aproximadamente la mitad de las consultas responde HTTP 503 (pruebe los reintentos)
    lento         cada respuesta tarda 15 segundos (pruebe el timeout)
    negativos     el 30 % de las lecturas devuelve lluvia negativa
    esquema       el campo lluvia_mm se entrega como precip_mm (cambio de esquema)
"""
import argparse, csv, json, os, random, time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

AQUI = os.path.dirname(os.path.abspath(__file__))
ARCHIVO = os.path.join(AQUI, "lecturas_api.csv")


def a_fecha(txt):
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d", "%d/%m/%Y %H:%M"):
        try:
            return datetime.strptime(txt, fmt)
        except ValueError:
            pass
    return None


def a_valor(txt):
    if txt == "":
        return None
    try:
        return float(txt)
    except ValueError:
        return txt          # p. ej. "7,5": se entrega como texto, igual que lo envía el sistema de origen


def cargar():
    datos = []
    with open(ARCHIVO, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            datos.append({"estacion_id": r["estacion_id"], "ts": r["ts"], "_ts": a_fecha(r["ts"]),
                          "lluvia_mm": a_valor(r["lluvia_mm"]), "nivel_m": a_valor(r["nivel_m"]), "temp_c": a_valor(r["temp_c"])})
    datos.sort(key=lambda d: (d["_ts"] is None, d["_ts"] or datetime.min))
    return datos


DATOS = cargar()
MODO = "normal"


class Manejador(BaseHTTPRequestHandler):
    def _json(self, codigo, cuerpo):
        data = json.dumps(cuerpo, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        print(f"[{datetime.now():%H:%M:%S}] {self.address_string()} {fmt % args}")

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        partes = [p for p in url.path.split("/") if p]

        if partes == ["salud"]:
            return self._json(200, {"estado": "ok", "modo": MODO, "registros": len(DATOS)})
        if partes == ["estaciones"]:
            return self._json(200, sorted({d["estacion_id"] for d in DATOS}))

        estacion = None
        if len(partes) == 3 and partes[0] == "estaciones" and partes[2] == "lecturas":
            estacion = partes[1]
        elif partes != ["lecturas"]:
            return self._json(404, {"error": "Ruta no encontrada", "rutas": ["/salud", "/estaciones", "/lecturas", "/estaciones/{id}/lecturas"]})

        if MODO == "error500":
            return self._json(500, {"error": "Error interno del servidor (simulado)"})
        if MODO == "intermitente" and random.random() < 0.5:
            return self._json(503, {"error": "Servicio no disponible temporalmente (simulado)"})
        if MODO == "lento":
            time.sleep(15)

        desde = a_fecha(q["desde"]) if q.get("desde") else None
        hasta = a_fecha(q["hasta"]) if q.get("hasta") else None
        if (q.get("desde") and desde is None) or (q.get("hasta") and hasta is None):
            return self._json(400, {"error": "Formato de fecha no válido. Use AAAA-MM-DDTHH:MM:SS"})
        try:
            pagina = max(1, int(q.get("pagina", 1)))
            limite = min(10000, max(1, int(q.get("limite", 5000))))
        except ValueError:
            return self._json(400, {"error": "pagina y limite deben ser números enteros"})

        sel = [d for d in DATOS
               if (estacion is None or d["estacion_id"] == estacion)
               and (desde is None or (d["_ts"] is not None and d["_ts"] > desde))
               and (hasta is None or (d["_ts"] is not None and d["_ts"] <= hasta))]
        total = len(sel)
        bloque = sel[(pagina - 1) * limite: pagina * limite]
        rnd = random.Random(pagina)
        salida = []
        for d in bloque:
            r = {k: v for k, v in d.items() if k != "_ts"}
            if MODO == "negativos" and rnd.random() < 0.30:
                r["lluvia_mm"] = -round(rnd.uniform(0.5, 6), 1)
            if MODO == "esquema":
                r["precip_mm"] = r.pop("lluvia_mm")
            salida.append(r)
        self._json(200, {"pagina": pagina, "limite": limite, "total_registros": total,
                         "total_paginas": max(1, -(-total // limite)), "datos": salida})


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="API simulada de lecturas HidroDatos")
    ap.add_argument("--puerto", type=int, default=8000)
    ap.add_argument("--modo", default="normal", choices=["normal", "error500", "intermitente", "lento", "negativos", "esquema"])
    a = ap.parse_args()
    MODO = a.modo
    print(f"API HidroDatos en http://localhost:{a.puerto}  ·  modo: {MODO}  ·  {len(DATOS)} lecturas")
    print("Pruebe: http://localhost:%d/lecturas?desde=2026-10-30T00:00:00&limite=10" % a.puerto)
    ThreadingHTTPServer(("0.0.0.0", a.puerto), Manejador).serve_forever()
