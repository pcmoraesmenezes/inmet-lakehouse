"""Descobre como ler um CSV de terceiro antes de carregar."""
import re


def formato(conteudo: bytes) -> tuple[str, str]:
    """Codificação e separador, pelo arquivo inteiro e pela primeira linha."""
    try:
        conteudo.decode("utf-8")
        codificacao = "UTF-8"
    except UnicodeDecodeError:
        codificacao = "ISO-8859-1"
    cabecalho = conteudo.split(b"\n", 1)[0]
    return codificacao, ";" if cabecalho.count(b";") >= cabecalho.count(b",") else ","


def delta_column_name(name: str) -> str:
    # O Delta recusa estes caracteres em nome de coluna.
    return re.sub(r"[ ,;{}()\n\t=]+", "_", name.strip().lstrip("\ufeff"))
