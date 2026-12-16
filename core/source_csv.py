"""Finds out how to read a third party CSV before loading it."""
import re


def formato(conteudo: bytes) -> tuple[str, str]:
    """Encoding and separator, from the whole file and from the first line."""
    try:
        conteudo.decode("utf-8")
        codificacao = "UTF-8"
    except UnicodeDecodeError:
        codificacao = "ISO-8859-1"
    cabecalho = conteudo.split(b"\n", 1)[0]
    return codificacao, ";" if cabecalho.count(b";") >= cabecalho.count(b",") else ","


def delta_column_name(name: str) -> str:
    # Delta rejects these characters in a column name.
    return re.sub(r"[ ,;{}()\n\t=]+", "_", name.strip().lstrip("\ufeff"))
