"""Extract: opens the raw zips and reads the CSV files as raw text, without interpreting anything."""
import csv
import io
import itertools
import json
import re
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MG_CSV_DIR = ROOT / "work" / "csv_mg"
METADATA_LINES = 8
CODE_AND_NAME_IN_FILE = re.compile(
    r"INMET_[A-Z]+_[A-Z]{2}_(?P<station_code>[A-Z]\d+)_(?P<name>.+)_\d\d-\d\d-\d{4}_A_\d\d-\d\d-\d{4}\.CSV", re.I)


def extract_mg_csv() -> None:
    for linha in (ROOT / "raw" / "manifest.jsonl").read_text(encoding="utf-8").splitlines():
        reg = json.loads(linha)
        pasta = MG_CSV_DIR / str(reg["year"])
        pasta.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(ROOT / reg["arquivo"]) as z:
            membros = [m for m in z.infolist() if "_MG_" in m.filename and not m.is_dir()]
            for m in membros:
                (pasta / Path(m.filename).name).write_bytes(z.read(m))
        print(f"{reg['year']}: {len(membros)} MG CSV files")


def list_files(year: int) -> list[Path]:
    return sorted((MG_CSV_DIR / str(year)).glob("*.CSV"))


def separar(fonte) -> tuple[list[str], list[list[str]]]:
    linhas = list(csv.reader(fonte, delimiter=";"))
    metadados = [l[1] for l in linhas[:METADATA_LINES]]
    dados = [l for l in linhas[METADATA_LINES + 1:] if l]
    return metadados, dados


def read_raw(caminho: Path) -> tuple[list[str], list[list[str]]]:
    with caminho.open(encoding="latin-1", newline="") as fh:
        return separar(fh)


def _csv_from_zip(year: int, state: str | None = None):
    registros = map(json.loads, (ROOT / "raw" / "manifest.jsonl").read_text(encoding="utf-8").splitlines())
    registro = next(r for r in registros if r["year"] == year)
    with zipfile.ZipFile(ROOT / registro["arquivo"]) as z:
        for membro in sorted(z.infolist(), key=lambda m: m.filename):
            name = Path(membro.filename).name
            if membro.is_dir() or not name.upper().endswith(".CSV") or (state and f"_{state}_" not in name):
                continue
            with z.open(membro) as bruto:
                yield name, io.TextIOWrapper(bruto, encoding="latin-1", newline="")


def read_from_zip(year: int, state: str | None = None):
    """Returns (file name, (metadata, data)) of each CSV of the year, read straight from the zip."""
    for name, texto in _csv_from_zip(year, state):
        yield name, separar(texto)


def headers_from_zip(year: int):
    """Returns (file name, metadata) of each CSV of the year, reading only the metadata lines."""
    for name, texto in _csv_from_zip(year):
        yield name, [linha[1] for linha in itertools.islice(csv.reader(texto, delimiter=";"), METADATA_LINES)]


if __name__ == "__main__":
    extract_mg_csv()
