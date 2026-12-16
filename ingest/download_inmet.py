"""Downloads the yearly INMET zips to raw and records each download in the manifest."""
import hashlib
import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RAW = Path("/Volumes/workspace/inmet/raw")
MANIFEST = RAW / "manifest.jsonl"
URL = "https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip"
CHUNK = 1 << 20


def transferir(url: str, destino: Path) -> dict:
    destino.parent.mkdir(parents=True, exist_ok=True)
    pedido = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    sha = hashlib.sha256()
    with urllib.request.urlopen(pedido, timeout=120) as resp, destino.open("wb") as saida:
        esperado = int(resp.headers["Content-Length"])
        ultima_mod = resp.headers.get("Last-Modified")
        while bloco := resp.read(CHUNK):
            sha.update(bloco)
            saida.write(bloco)
    tamanho = destino.stat().st_size
    if tamanho != esperado:
        destino.unlink()
        raise RuntimeError(f"{url}: received {tamanho} of {esperado} bytes")
    return {"url": url, "bytes": tamanho, "sha256": sha.hexdigest(), "last_modified": ultima_mod}


def baixar(year: int) -> dict:
    agora = datetime.now(timezone.utc)
    destino = RAW / "zips" / str(year) / f"{agora:%Y%m%dT%H%M%SZ}.zip"
    return {"year": year, **transferir(URL.format(year=year), destino), "arquivo": str(destino.relative_to(RAW)),
            "baixado_em": agora.isoformat(timespec="seconds")}


def registrar(manifesto: Path, registro: dict) -> None:
    linhas = manifesto.read_text(encoding="utf-8") if manifesto.exists() else ""
    tmp = manifesto.with_name(manifesto.name + ".tmp")
    tmp.write_text(linhas + json.dumps(registro, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(manifesto)


def main(anos: list[int]) -> None:
    RAW.mkdir(exist_ok=True)
    for year in anos:
        registro = baixar(year)
        registrar(MANIFEST, registro)
        print(f"{year}: {registro['bytes']} bytes, sha256 {registro['sha256'][:16]}, Last-Modified {registro['last_modified']}")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.lstrip("-").isdigit()])
