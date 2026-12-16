"""Download que só repete o que mudou na origem, com manifesto."""
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from ingest.download_inmet import registrar, transferir


def versao_na_origem(url: str) -> tuple[int, str]:
    pedido = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(pedido, timeout=60) as resp:
        return int(resp.headers["Content-Length"]), resp.headers.get("Last-Modified")


def baixados(manifesto: Path) -> dict[str, tuple[int, str]]:
    if not manifesto.exists():
        return {}
    registros = (json.loads(linha) for linha in manifesto.read_text(encoding="utf-8").splitlines())
    return {r["url"]: (r["bytes"], r["last_modified"]) for r in registros}


def baixar_se_mudou(url: str, raw: Path, manifesto: Path, ja: dict, extras: dict) -> int:
    nome = Path(url.rsplit("/", 1)[1])
    if ja.get(url) == versao_na_origem(url):
        print(f"{nome}: sem mudança")
        return 0
    agora = datetime.now(timezone.utc)
    destino = raw / nome.stem / f"{agora:%Y%m%dT%H%M%SZ}{nome.suffix}"
    registro = {**extras, **transferir(url, destino), "arquivo": str(destino.relative_to(raw)),
                "baixado_em": agora.isoformat(timespec="seconds")}
    registrar(manifesto, registro)
    print(f"{nome}: {registro['bytes'] / 1e6:.1f} MB, sha256 {registro['sha256'][:16]}")
    return registro["bytes"]
