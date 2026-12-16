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


def read_zip(path: Path):
    with zipfile.ZipFile(path) as z:
        for member in z.infolist():
            if not member.is_dir() and member.filename.upper().endswith(".CSV"):
                yield Path(member.filename).name, z.read(member)


def as_number(text: str) -> float:
    try:
        return float(text.strip(";").replace(",", "."))
    except ValueError:
        return float("nan")


def inspect_delivery(source_files) -> tuple[list[str], dict[str, SimpleNamespace]]:
    """Takes (name, content) pairs and returns the problems of the files and the data of each station."""
    problems, stations, series_seen = [], {}, {}
    for name, content in source_files:
        rows = [l for l in content.splitlines() if l.strip()]
        data_rows = [l for l in rows if DATA_LINE.match(l)]
        header = [l.decode("latin-1") for l in rows if not DATA_LINE.match(l)]
        if len(header) != HEADER_LINES:
            problems.append(f"{name}: {len(header)} lines without a recognised date, expected {HEADER_LINES}")
            continue
        if header[-1].upper().rstrip(";").split(";")[2:] != MEASURE_HEADERS:
            problems.append(f"{name}: columns differ from the expected ones")
            continue
        if (not data_rows or any(l.count(b";") + 1 != FIELDS_PER_LINE for l in data_rows)
                or data_rows[-1].split(b";")[1][:2] != LAST_HOUR):
            problems.append(f"{name}: truncated file or incomplete row")
            continue
        measures = [l.split(b";", 2)[2] for l in data_rows if any(v not in NO_VALUE for v in l.split(b";")[2:])]
        if measures:
            series_hash = hashlib.sha256(b"\n".join(measures)).digest()
            if series_hash in series_seen:
                problems.append(f"{name}: same measures as {series_seen[series_hash]}")
            series_seen[series_hash] = name
        fields = dict(l.split(";", 1) for l in header[:-1])
        station_code = CODE_IN_NAME.match(name).group(1)
        if station_code in stations:
            problems.append(f"{name}: code {station_code} repeated in the delivery")
        stations[station_code] = SimpleNamespace(lat=as_number(fields["LATITUDE:"]), lon=as_number(fields["LONGITUDE:"]),
                                        alt=as_number(fields["ALTITUDE:"]), rows=len(measures))
    return problems, stations


def republication_problems(new_stations: dict, published_stations: dict) -> list[str]:
    problems = []
    for station_code, before in sorted(published_stations.items()):
        now = new_stations.get(station_code)
        if now is None:
            problems.append(f"{station_code}: published and missing from the delivery")
            continue
        if has_moved(before, now):
            problems.append(f"{station_code}: position or altitude changed, from {before.lat}, {before.lon}, {before.alt} "
                             f"to {now.lat}, {now.lon}, {now.alt}")
        if now.rows < before.rows:
            problems.append(f"{station_code}: {before.rows} rows published and {now.rows} in the delivery")
    return problems


def unit_problems(means: dict, reference: dict) -> list[str]:
    problems = []
    for column, before in reference.items():
        if not before:
            continue
        now = means.get(column)
        if now is None or not ACCEPTED_RATIO[0] <= now / before <= ACCEPTED_RATIO[1]:
            problems.append(f"{column}: mean {now} against {before:.2f} published")
    return problems
