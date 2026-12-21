"""Extract: opens the raw zips and reads the CSV files as raw text, without interpreting anything."""
import csv
import io
import itertools
import json
import os
import re
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = Path(os.environ.get("INMET_RAW", ROOT / "raw"))
MG_CSV_DIR = ROOT / "work" / "csv_mg"
METADATA_LINES = 8
CODE_AND_NAME_IN_FILE = re.compile(
    r"INMET_[A-Z]+_[A-Z]{2}_(?P<station_code>[A-Z]\d+)_(?P<name>.+)_\d\d-\d\d-\d{4}_A_\d\d-\d\d-\d{4}\.CSV", re.I)


def extract_mg_csv() -> None:
    for row in (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines():
        reg = json.loads(row)
        pasta = MG_CSV_DIR / str(reg["year"])
        pasta.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(RAW / reg["source_file"]) as z:
            members = [m for m in z.infolist() if "_MG_" in m.filename and not m.is_dir()]
            for m in members:
                (pasta / Path(m.filename).name).write_bytes(z.read(m))
        print(f"{reg['year']}: {len(members)} MG CSV files")


def list_files(year: int) -> list[Path]:
    return sorted((MG_CSV_DIR / str(year)).glob("*.CSV"))


def split_rows(source_type) -> tuple[list[str], list[list[str]]]:
    rows = list(csv.reader(source_type, delimiter=";"))
    metadata = [l[1] for l in rows[:METADATA_LINES]]
    data_rows = [l for l in rows[METADATA_LINES + 1:] if l]
    return metadata, data_rows


def read_raw(path: Path) -> tuple[list[str], list[list[str]]]:
    with path.open(encoding="latin-1", newline="") as fh:
        return split_rows(fh)


def _csv_from_zip(year: int, state: str | None = None):
    records = map(json.loads, (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines())
    record = next(r for r in records if r["year"] == year)
    with zipfile.ZipFile(RAW / record["source_file"]) as z:
        for member in sorted(z.infolist(), key=lambda m: m.filename):
            name = Path(member.filename).name
            if member.is_dir() or not name.upper().endswith(".CSV") or (state and f"_{state}_" not in name):
                continue
            with z.open(member) as raw_data:
                yield name, io.TextIOWrapper(raw_data, encoding="latin-1", newline="")


def read_from_zip(year: int, state: str | None = None):
    """Returns (file name, (metadata, data)) of each CSV of the year, read straight from the zip."""
    for name, text in _csv_from_zip(year, state):
        yield name, split_rows(text)


def headers_from_zip(year: int):
    """Returns (file name, metadata) of each CSV of the year, reading only the metadata lines."""
    for name, text in _csv_from_zip(year):
        yield name, [row[1] for row in itertools.islice(csv.reader(text, delimiter=";"), METADATA_LINES)]


if __name__ == "__main__":
    extract_mg_csv()
