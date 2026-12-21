"""Lista negra de los boletines provinciales, pedida por el cliente el 16/12/2026.

Aparta los anuncios que convocan algo que no es empleo publico: juntas de
comunidades de regantes, subvenciones, concesiones de uso o levantamientos de
actas. Es la misma regla que aplica el extractor nuevo (`filtro_titulo.py` y
`filtros.yaml`), escrita aqui para el extractor que corre en PRE y PRO.

Las expresiones se buscan completas, en el titulo y en todo el texto. Si solo
aparecen en el texto y el anuncio trae ademas una expresion propia de una
oferta de empleo, no se aparta: los temarios de las oposiciones citan los
procedimientos de concesion de subvenciones.
"""

import re
import unicodedata

TERMINOS = (
    # Lista del cliente.
    "junta general ordinaria",
    "junta general extraordinaria",
    "asamblea general",
    "regimen de concurrencia",
    "convocan subvenciones",
    "convocatoria de subvenciones",
    "concesion de subvenciones",
    "concesion de la subvencion",
    "concesion de becas",
    "convocatoria de prestaciones asistenciales",
    "concesion de uso privativo",
    "enajenacion de bienes",
    "levantamiento de actas",
    # Variantes de los mismos anuncios que la lista literal deja pasar.
    "junta general",
    "junta ordinaria",
    "capitulo general",
    "concesion demanial",
    "concesiones demaniales",
    "bdns",
)

EMPLEO = (
    "oferta de empleo publico",
    "ofertas de empleo publico",
    "proceso selectivo",
    "procesos selectivos",
    "pruebas selectivas",
    "concurso oposicion",
    "concurso-oposicion",
    "oposicion libre",
    "convocatoria de oposicion",
    "bolsa de empleo",
    "bolsa de trabajo",
    "plantilla de personal",
    "funcionario de carrera",
    "funcionario interino",
    "personal laboral fijo",
    "personal laboral temporal",
)


def normalizar(texto):
    """Minusculas, sin acentos y con los espacios y saltos colapsados."""
    descompuesto = unicodedata.normalize("NFD", texto or "")
    sin_acentos = "".join(
        c for c in descompuesto if unicodedata.category(c) != "Mn")
    return " ".join(sin_acentos.lower().split())


def _primero(terminos, texto):
    """Primer termino que aparece como expresion completa, o None."""
    for termino in terminos:
        if re.search(r"\b" + re.escape(termino) + r"(?:es|s)?\b", texto):
            return termino
    return None


def motivo_descarte(titulo, texto):
    """Devuelve la expresion por la que se aparta el anuncio, o None."""
    titulo = normalizar(titulo)
    termino = _primero(TERMINOS, titulo)
    if termino:
        return termino + " (titulo)"
    texto = normalizar(texto)
    termino = _primero(TERMINOS, texto)
    if termino and not _primero(EMPLEO, titulo + " " + texto):
        return termino + " (texto)"
    return None
