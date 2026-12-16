"""Extrai: abre os zips do raw e lê os CSV como texto bruto, sem interpretar nada."""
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
    r"INMET_[A-Z]+_[A-Z]{2}_(?P<cod>[A-Z]\d+)_(?P<nome>.+)_\d\d-\d\d-\d{4}_A_\d\d-\d\d-\d{4}\.CSV", re.I)


def extract_mg_csv() -> None:
    for linha in (ROOT / "raw" / "manifest.jsonl").read_text(encoding="utf-8").splitlines():
        reg = json.loads(linha)
        pasta = MG_CSV_DIR / str(reg["ano"])
        pasta.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(ROOT / reg["arquivo"]) as z:
            membros = [m for m in z.infolist() if "_MG_" in m.filename and not m.is_dir()]
            for m in membros:
                (pasta / Path(m.filename).name).write_bytes(z.read(m))
        print(f"{reg['ano']}: {len(membros)} CSV de MG")


def list_files(ano: int) -> list[Path]:
    return sorted((MG_CSV_DIR / str(ano)).glob("*.CSV"))


def separar(fonte) -> tuple[list[str], list[list[str]]]:
    linhas = list(csv.reader(fonte, delimiter=";"))
    metadados = [l[1] for l in linhas[:METADATA_LINES]]
    dados = [l for l in linhas[METADATA_LINES + 1:] if l]
    return metadados, dados


def read_raw(caminho: Path) -> tuple[list[str], list[list[str]]]:
    with caminho.open(encoding="latin-1", newline="") as fh:
        return separar(fh)


def _csv_from_zip(ano: int, uf: str | None = None):
    registros = map(json.loads, (ROOT / "raw" / "manifest.jsonl").read_text(encoding="utf-8").splitlines())
    registro = next(r for r in registros if r["ano"] == ano)
    with zipfile.ZipFile(ROOT / registro["arquivo"]) as z:
        for membro in sorted(z.infolist(), key=lambda m: m.filename):
            nome = Path(membro.filename).name
            if membro.is_dir() or not nome.upper().endswith(".CSV") or (uf and f"_{uf}_" not in nome):
                continue
            with z.open(membro) as bruto:
                yield nome, io.TextIOWrapper(bruto, encoding="latin-1", newline="")


def read_from_zip(ano: int, uf: str | None = None):
    """Devolve (nome do arquivo, (metadados, dados)) de cada CSV do ano, lido direto do zip."""
    for nome, texto in _csv_from_zip(ano, uf):
        yield nome, separar(texto)


def headers_from_zip(ano: int):
    """Devolve (nome do arquivo, metadados) de cada CSV do ano, lendo só as linhas de metadados."""
    for nome, texto in _csv_from_zip(ano):
        yield nome, [linha[1] for linha in itertools.islice(csv.reader(texto, delimiter=";"), METADATA_LINES)]


if __name__ == "__main__":
    extract_mg_csv()
