"""
Escribe valores en el libro de plantillas del equipo (Equipo_X_Plantillas_HidroDatos.xlsx)
sin dependencias externas y sin alterar formatos.

- Si el libro del equipo no existe, se crea como copia de la plantilla original de recursos/.
- Solo se modifican las celdas indicadas; lo que el equipo haya escrito en otras celdas se conserva.
- Se mantiene el estilo de cada celda (celdas amarillas) y se ajusta el alto de la fila al texto.

Uso desde otro script:
    from plantillas_xlsx import escribir
    escribir("1.3 Perfil fuentes", {"B5": 61918, "C5": "id_orden"})
"""
import html
import math
import re
import shutil
import zipfile
from pathlib import Path

AQUI = Path(__file__).resolve().parent
PLANTILLA = AQUI.parent / "recursos" / "03_plantillas" / "Plantillas_HidroDatos_Curso11.xlsx"
LIBRO_EQUIPO = AQUI / "Equipo_X_Plantillas_HidroDatos.xlsx"


def _ruta_hoja(z, nombre):
    wb = z.read("xl/workbook.xml").decode("utf8")
    rels = z.read("xl/_rels/workbook.xml.rels").decode("utf8")
    for attrs in re.findall(r"<sheet ([^>]*)/>", wb):
        n = html.unescape(re.search(r'name="([^"]+)"', attrs).group(1))
        if n == nombre:
            rid = re.search(r'r:id="([^"]+)"', attrs).group(1)
            rel = re.search(r'<Relationship [^>]*Id="%s"[^>]*/>' % rid, rels).group(0)
            destino = re.search(r'Target="([^"]+)"', rel).group(1).lstrip("/")
            return destino if destino.startswith("xl/") else "xl/" + destino
    raise KeyError("No existe la hoja %r" % nombre)


def _col_a_num(col):
    n = 0
    for ch in col:
        n = n * 26 + ord(ch) - 64
    return n


def _celda_xml(ref, estilo, valor):
    s = ' s="%s"' % estilo if estilo else ""
    if valor is None or valor == "":
        return '<c r="%s"%s/>' % (ref, s)
    if isinstance(valor, (int, float)) and not isinstance(valor, bool):
        return '<c r="%s"%s><v>%s</v></c>' % (ref, s, repr(valor))
    texto = html.escape(str(valor), quote=False)
    return '<c r="%s"%s t="inlineStr"><is><t xml:space="preserve">%s</t></is></c>' % (ref, s, texto)


def escribir(hoja, valores, libro=LIBRO_EQUIPO, ajustar_alto=True):
    """valores: {"B5": 123, "I5": "texto", ...}"""
    libro = Path(libro)
    if not libro.exists():
        shutil.copyfile(PLANTILLA, libro)
    with zipfile.ZipFile(libro) as z:
        contenido = {n: z.read(n) for n in z.namelist()}
        infos = z.infolist()
        ruta = _ruta_hoja(z, hoja)
    x = contenido[ruta].decode("utf8")

    anchos = {}
    for mn, mx, w in re.findall(r'<col [^>]*?width="([\d.]+)"[^>]*?min="(\d+)" max="(\d+)"', x) and \
            [(int(a), int(b), float(c)) for c, a, b in re.findall(r'<col [^>]*?width="([\d.]+)"[^>]*?min="(\d+)" max="(\d+)"', x)]:
        for k in range(mn, mx + 1):
            anchos[k] = w

    filas_tocadas = {}
    for ref, valor in valores.items():
        col, fila = re.match(r"([A-Z]+)(\d+)$", ref).groups()
        m_fila = re.search(r'<row r="%s"[^>]*>(.*?)</row>|<row r="%s"[^>]*/>' % (fila, fila), x, re.S)
        if not m_fila:
            raise KeyError("La fila %s no existe en la hoja %r (agregue filas en Excel)" % (fila, hoja))
        fila_xml = m_fila.group(0)
        m_c = re.search(r'<c r="%s"(?: [^>]*)?(?:/>|>.*?</c>)' % ref, fila_xml, re.S)
        if m_c:
            est = re.search(r' s="(\d+)"', m_c.group(0))
            nueva = fila_xml.replace(m_c.group(0), _celda_xml(ref, est.group(1) if est else None, valor))
        else:  # insertar la celda en orden de columna
            celdas = list(re.finditer(r'<c r="([A-Z]+)\d+"', fila_xml))
            pos = next((c.start() for c in celdas if _col_a_num(c.group(1)) > _col_a_num(col)),
                       fila_xml.rfind("</row>"))
            nueva = fila_xml[:pos] + _celda_xml(ref, None, valor) + fila_xml[pos:]
        x = x.replace(fila_xml, nueva)
        if isinstance(valor, str):
            ancho = anchos.get(_col_a_num(col), 10)
            lineas = sum(max(1, math.ceil(len(p) * 1.1 / ancho)) for p in valor.split("\n"))
            filas_tocadas[fila] = max(filas_tocadas.get(fila, 1), lineas)

    if ajustar_alto:
        for fila, lineas in filas_tocadas.items():
            alto = max(30, 15 * lineas + 4)
            m = re.search(r'<row r="%s"([^>]*)>' % fila, x)
            attrs = m.group(1)
            attrs = re.sub(r' ht="[\d.]+"', "", attrs).replace(' customHeight="1"', "")
            x = x.replace(m.group(0), '<row r="%s"%s ht="%d" customHeight="1">' % (fila, attrs, alto), 1)

    contenido[ruta] = x.encode("utf8")
    tmp = libro.with_suffix(".tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
        for info in infos:
            zout.writestr(info, contenido[info.filename])
    tmp.replace(libro)
    return libro
