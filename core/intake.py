"""Conferências de uma entrega antes de publicar: os arquivos em si e a diferença para o que já está publicado."""
import hashlib
import re
import zipfile
from pathlib import Path
from types import SimpleNamespace

from core.dimension import has_moved

DATA_LINE = re.compile(rb"^\d{4}[-/]\d{2}[-/]\d{2};")
CODE_IN_NAME = re.compile(r"^INMET_[A-Z]+_[A-Z]{2}_([A-Z]\d+)_", re.I)
NO_VALUE = (b"", b"-9999")
HEADER_LINES = 9
FIELDS_PER_LINE = 20
# Todo arquivo termina na ultima hora de um dia, inclusive o de estacao que parou no meio do ano.
LAST_HOUR = b"23"
MEASURE_HEADERS = [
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
ACCEPTED_RATIO = (0.8, 1.25)


class IntakeRejected(RuntimeError):
    pass


def read_zip(caminho: Path):
    with zipfile.ZipFile(caminho) as z:
        for membro in z.infolist():
            if not membro.is_dir() and membro.filename.upper().endswith(".CSV"):
                yield Path(membro.filename).name, z.read(membro)


def numero(texto: str) -> float:
    try:
        return float(texto.strip(";").replace(",", "."))
    except ValueError:
        return float("nan")


def inspect_delivery(arquivos) -> tuple[list[str], dict[str, SimpleNamespace]]:
    """Recebe pares (nome, conteúdo) e devolve os problemas dos arquivos e os dados de cada estação."""
    problemas, estacoes, series = [], {}, {}
    for name, conteudo in arquivos:
        linhas = [l for l in conteudo.splitlines() if l.strip()]
        dados = [l for l in linhas if DATA_LINE.match(l)]
        cabecalho = [l.decode("latin-1") for l in linhas if not DATA_LINE.match(l)]
        if len(cabecalho) != HEADER_LINES:
            problemas.append(f"{name}: {len(cabecalho)} linhas sem data reconhecida, esperadas {HEADER_LINES}")
            continue
        if cabecalho[-1].upper().rstrip(";").split(";")[2:] != MEASURE_HEADERS:
            problemas.append(f"{name}: colunas diferentes das esperadas")
            continue
        if (not dados or any(l.count(b";") + 1 != FIELDS_PER_LINE for l in dados)
                or dados[-1].split(b";")[1][:2] != LAST_HOUR):
            problemas.append(f"{name}: arquivo cortado ou com linha incompleta")
            continue
        medidas = [l.split(b";", 2)[2] for l in dados if any(v not in NO_VALUE for v in l.split(b";")[2:])]
        if medidas:
            serie = hashlib.sha256(b"\n".join(medidas)).digest()
            if serie in series:
                problemas.append(f"{name}: mesmas medidas de {series[serie]}")
            series[serie] = name
        campos = dict(l.split(";", 1) for l in cabecalho[:-1])
        station_code = CODE_IN_NAME.match(name).group(1)
        if station_code in estacoes:
            problemas.append(f"{name}: código {station_code} repetido na entrega")
        estacoes[station_code] = SimpleNamespace(lat=numero(campos["LATITUDE:"]), lon=numero(campos["LONGITUDE:"]),
                                        alt=numero(campos["ALTITUDE:"]), linhas=len(medidas))
    return problemas, estacoes


def republication_problems(novas: dict, publicadas: dict) -> list[str]:
    problemas = []
    for station_code, antes in sorted(publicadas.items()):
        agora = novas.get(station_code)
        if agora is None:
            problemas.append(f"{station_code}: publicada e ausente da entrega")
            continue
        if has_moved(antes, agora):
            problemas.append(f"{station_code}: posição ou altitude mudou, de {antes.lat}, {antes.lon}, {antes.alt} "
                             f"para {agora.lat}, {agora.lon}, {agora.alt}")
        if agora.linhas < antes.linhas:
            problemas.append(f"{station_code}: {antes.linhas} linhas publicadas e {agora.linhas} na entrega")
    return problemas


def unit_problems(medias: dict, referencia: dict) -> list[str]:
    problemas = []
    for coluna, antes in referencia.items():
        if not antes:
            continue
        agora = medias.get(coluna)
        if agora is None or not ACCEPTED_RATIO[0] <= agora / antes <= ACCEPTED_RATIO[1]:
            problemas.append(f"{coluna}: média {agora} contra {antes:.2f} publicada")
    return problemas
