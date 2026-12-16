"""Conferências de uma entrega antes de publicar: os arquivos em si e a diferença para o que já está publicado."""
import hashlib
import re
import zipfile
from pathlib import Path
from types import SimpleNamespace

from core.dimension import mudou

LINHA_DE_DADO = re.compile(rb"^\d{4}[-/]\d{2}[-/]\d{2};")
CODIGO_NO_NOME = re.compile(r"^INMET_[A-Z]+_[A-Z]{2}_([A-Z]\d+)_", re.I)
SEM_VALOR = (b"", b"-9999")
LINHAS_DE_CABECALHO = 9
CAMPOS_POR_LINHA = 20
# Todo arquivo termina na ultima hora de um dia, inclusive o de estacao que parou no meio do ano.
ULTIMA_HORA = b"23"
COLUNAS_DE_MEDIDA = [
    "PRECIPITAÇÃO TOTAL, HORÁRIO (MM)", "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (MB)",
    "PRESSÃO ATMOSFERICA MAX.NA HORA ANT. (AUT) (MB)", "PRESSÃO ATMOSFERICA MIN. NA HORA ANT. (AUT) (MB)",
    "RADIACAO GLOBAL (KJ/M²)", "TEMPERATURA DO AR - BULBO SECO, HORARIA (°C)", "TEMPERATURA DO PONTO DE ORVALHO (°C)",
    "TEMPERATURA MÁXIMA NA HORA ANT. (AUT) (°C)", "TEMPERATURA MÍNIMA NA HORA ANT. (AUT) (°C)",
    "TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (°C)", "TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (°C)",
    "UMIDADE REL. MAX. NA HORA ANT. (AUT) (%)", "UMIDADE REL. MIN. NA HORA ANT. (AUT) (%)",
    "UMIDADE RELATIVA DO AR, HORARIA (%)", "VENTO, DIREÇÃO HORARIA (GR) (° (GR))", "VENTO, RAJADA MAXIMA (M/S)",
    "VENTO, VELOCIDADE HORARIA (M/S)",
]
# A media nacional de um ano fica entre 0,90 e 1,08 vez a dos outros; troca de unidade cai bem fora.
RAZAO_ACEITA = (0.8, 1.25)


class EntradaRecusada(RuntimeError):
    pass


def ler_zip(caminho: Path):
    with zipfile.ZipFile(caminho) as z:
        for membro in z.infolist():
            if not membro.is_dir() and membro.filename.upper().endswith(".CSV"):
                yield Path(membro.filename).name, z.read(membro)


def numero(texto: str) -> float:
    try:
        return float(texto.strip(";").replace(",", "."))
    except ValueError:
        return float("nan")


def inspecionar(arquivos) -> tuple[list[str], dict[str, SimpleNamespace]]:
    """Recebe pares (nome, conteúdo) e devolve os problemas dos arquivos e os dados de cada estação."""
    problemas, estacoes, series = [], {}, {}
    for nome, conteudo in arquivos:
        linhas = [l for l in conteudo.splitlines() if l.strip()]
        dados = [l for l in linhas if LINHA_DE_DADO.match(l)]
        cabecalho = [l.decode("latin-1") for l in linhas if not LINHA_DE_DADO.match(l)]
        if len(cabecalho) != LINHAS_DE_CABECALHO:
            problemas.append(f"{nome}: {len(cabecalho)} linhas sem data reconhecida, esperadas {LINHAS_DE_CABECALHO}")
            continue
        if cabecalho[-1].upper().rstrip(";").split(";")[2:] != COLUNAS_DE_MEDIDA:
            problemas.append(f"{nome}: colunas diferentes das esperadas")
            continue
        if (not dados or any(l.count(b";") + 1 != CAMPOS_POR_LINHA for l in dados)
                or dados[-1].split(b";")[1][:2] != ULTIMA_HORA):
            problemas.append(f"{nome}: arquivo cortado ou com linha incompleta")
            continue
        medidas = [l.split(b";", 2)[2] for l in dados if any(v not in SEM_VALOR for v in l.split(b";")[2:])]
        if medidas:
            serie = hashlib.sha256(b"\n".join(medidas)).digest()
            if serie in series:
                problemas.append(f"{nome}: mesmas medidas de {series[serie]}")
            series[serie] = nome
        campos = dict(l.split(";", 1) for l in cabecalho[:-1])
        cod = CODIGO_NO_NOME.match(nome).group(1)
        if cod in estacoes:
            problemas.append(f"{nome}: código {cod} repetido na entrega")
        estacoes[cod] = SimpleNamespace(lat=numero(campos["LATITUDE:"]), lon=numero(campos["LONGITUDE:"]),
                                        alt=numero(campos["ALTITUDE:"]), linhas=len(medidas))
    return problemas, estacoes


def problemas_da_republicacao(novas: dict, publicadas: dict) -> list[str]:
    problemas = []
    for cod, antes in sorted(publicadas.items()):
        agora = novas.get(cod)
        if agora is None:
            problemas.append(f"{cod}: publicada e ausente da entrega")
            continue
        if mudou(antes, agora):
            problemas.append(f"{cod}: posição ou altitude mudou, de {antes.lat}, {antes.lon}, {antes.alt} "
                             f"para {agora.lat}, {agora.lon}, {agora.alt}")
        if agora.linhas < antes.linhas:
            problemas.append(f"{cod}: {antes.linhas} linhas publicadas e {agora.linhas} na entrega")
    return problemas


def problemas_de_unidade(medias: dict, referencia: dict) -> list[str]:
    problemas = []
    for coluna, antes in referencia.items():
        if not antes:
            continue
        agora = medias.get(coluna)
        if agora is None or not RAZAO_ACEITA[0] <= agora / antes <= RAZAO_ACEITA[1]:
            problemas.append(f"{coluna}: média {agora} contra {antes:.2f} publicada")
    return problemas
