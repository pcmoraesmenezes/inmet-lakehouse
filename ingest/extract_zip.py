"""Extracts the CSV files of a year from the raw zip to the volume, checking the sha256 against the manifest."""
import hashlib
import json
import zipfile
from pathlib import Path

CHUNK = 1 << 20


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def read_manifest(raw: Path) -> dict[int, dict]:
    records = (json.loads(l) for l in (raw / "manifest.jsonl").read_text(encoding="utf-8").splitlines())
    return {r["year"]: r for r in records}


def extract_year(raw: Path, year: int, record: dict, destination: Path, state: str | None = None) -> int:
    zip_path = raw / record["source_file"]
    obtained = sha256(zip_path)
    if obtained != record["sha256"]:
        raise ValueError(f"{record['source_file']} differs from the manifest: sha256 {obtained[:16]} against {record['sha256'][:16]}")
    pasta = destination / str(year)
    pasta.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as z:
        members = [m for m in z.infolist()
                   if not m.is_dir() and m.filename.upper().endswith(".CSV") and (state is None or f"_{state}_" in m.filename)]
        for m in members:
            target = pasta / Path(m.filename).name
            if not target.exists() or target.stat().st_size != m.file_size:
                target.write_bytes(z.read(m))
    return len(members)
