"""Extrai do zip do raw os CSV de um ano para o volume, conferindo o sha256 contra o manifesto."""
import hashlib
import json
import zipfile
from pathlib import Path

CHUNK = 1 << 20


def sha256(caminho: Path) -> str:
    h = hashlib.sha256()
    with caminho.open("rb") as fh:
        while bloco := fh.read(CHUNK):
            h.update(bloco)
    return h.hexdigest()


def read_manifest(raw: Path) -> dict[int, dict]:
    registros = (json.loads(l) for l in (raw / "manifest.jsonl").read_text(encoding="utf-8").splitlines())
    return {r["year"]: r for r in registros}


def extract_year(raw: Path, year: int, registro: dict, destino: Path, state: str | None = None) -> int:
    zip_path = raw / registro["arquivo"]
    obtido = sha256(zip_path)
    if obtido != registro["sha256"]:
        raise ValueError(f"{registro['arquivo']} diverge do manifesto: sha256 {obtido[:16]} contra {registro['sha256'][:16]}")
    pasta = destino / str(year)
    pasta.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as z:
        membros = [m for m in z.infolist()
                   if not m.is_dir() and m.filename.upper().endswith(".CSV") and (state is None or f"_{state}_" in m.filename)]
        for m in membros:
            alvo = pasta / Path(m.filename).name
            if not alvo.exists() or alvo.stat().st_size != m.file_size:
                alvo.write_bytes(z.read(m))
    return len(membros)
