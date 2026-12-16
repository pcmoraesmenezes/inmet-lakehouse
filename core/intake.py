"""Checks on a delivery before publishing: the files themselves and the difference to what is already published."""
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
# Every file ends at the last hour of a day, including a station that stopped in the middle of the year.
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
# A yearly national mean stays between 0.90 and 1.08 times the others; a unit swap falls far outside.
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
    """Takes (name, content) pairs and returns the problems of the files and the data of each station."""
    problemas, estacoes, series = [], {}, {}
    for name, conteudo in arquivos:
        linhas = [l for l in conteudo.splitlines() if l.strip()]
        dados = [l for l in linhas if DATA_LINE.match(l)]
        cabecalho = [l.decode("latin-1") for l in linhas if not DATA_LINE.match(l)]
        if len(cabecalho) != HEADER_LINES:
            problemas.append(f"{name}: {len(cabecalho)} lines without a recognised date, expected {HEADER_LINES}")
            continue
        if cabecalho[-1].upper().rstrip(";").split(";")[2:] != MEASURE_HEADERS:
            problemas.append(f"{name}: columns differ from the expected ones")
            continue
        if (not dados or any(l.count(b";") + 1 != FIELDS_PER_LINE for l in dados)
                or dados[-1].split(b";")[1][:2] != LAST_HOUR):
            problemas.append(f"{name}: truncated file or incomplete row")
            continue
        medidas = [l.split(b";", 2)[2] for l in dados if any(v not in NO_VALUE for v in l.split(b";")[2:])]
        if medidas:
            serie = hashlib.sha256(b"\n".join(medidas)).digest()
            if serie in series:
                problemas.append(f"{name}: same measures as {series[serie]}")
            series[serie] = name
        campos = dict(l.split(";", 1) for l in cabecalho[:-1])
        station_code = CODE_IN_NAME.match(name).group(1)
        if station_code in estacoes:
            problemas.append(f"{name}: code {station_code} repeated in the delivery")
        estacoes[station_code] = SimpleNamespace(lat=numero(campos["LATITUDE:"]), lon=numero(campos["LONGITUDE:"]),
                                        alt=numero(campos["ALTITUDE:"]), linhas=len(medidas))
    return problemas, estacoes


def republication_problems(novas: dict, publicadas: dict) -> list[str]:
    problemas = []
    for station_code, antes in sorted(publicadas.items()):
        agora = novas.get(station_code)
        if agora is None:
            problemas.append(f"{station_code}: published and missing from the delivery")
            continue
        if has_moved(antes, agora):
            problemas.append(f"{station_code}: position or altitude changed, from {antes.lat}, {antes.lon}, {antes.alt} "
                             f"to {agora.lat}, {agora.lon}, {agora.alt}")
        if agora.linhas < antes.linhas:
            problemas.append(f"{station_code}: {antes.linhas} rows published and {agora.linhas} in the delivery")
    return problemas


def unit_problems(medias: dict, referencia: dict) -> list[str]:
    problemas = []
    for coluna, antes in referencia.items():
        if not antes:
            continue
        agora = medias.get(coluna)
        if agora is None or not ACCEPTED_RATIO[0] <= agora / antes <= ACCEPTED_RATIO[1]:
            problemas.append(f"{coluna}: mean {agora} against {antes:.2f} published")
    return problemas
