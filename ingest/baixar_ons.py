"""Baixa a geração horária por usina do ONS para o raw e registra cada arquivo no manifesto.

Arquivo que não mudou na origem desde o último download é pulado, então rodar de novo retoma o que faltou.
Anos passados como argumento limitam o download.
"""
import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from ingest.baixar_inmet import registrar, transferir

RAW = Path("/Volumes/workspace/inmet/raw/ons")
MANIFESTO = RAW / "manifest.jsonl"
BASE = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/"
ANOS = range(2016, 2025)
# A partir deste ano o ONS publica um arquivo por mês.
PRIMEIRO_ANO_MENSAL = 2022


def nomes(ano: int) -> list[str]:
    if ano < PRIMEIRO_ANO_MENSAL:
        return [f"GERACAO_USINA-2_{ano}.parquet"]
    return [f"GERACAO_USINA-2_{ano}_{mes:02d}.parquet" for mes in range(1, 13)]


def versao_na_origem(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=60) as resp:
        return int(resp.headers["Content-Length"]), resp.headers.get("Last-Modified")


def baixados() -> dict[str, tuple[int, str]]:
    if not MANIFESTO.exists():
        return {}
    registros = (json.loads(linha) for linha in MANIFESTO.read_text(encoding="utf-8").splitlines())
    return {r["url"]: (r["bytes"], r["last_modified"]) for r in registros}


def main(anos: list[int]) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados()
    total = 0
    for ano in anos:
        for nome in nomes(ano):
            url = BASE + nome
            if ja.get(url) == versao_na_origem(url):
                print(f"{nome}: sem mudança")
                continue
            agora = datetime.now(timezone.utc)
            destino = RAW / Path(nome).stem / f"{agora:%Y%m%dT%H%M%SZ}.parquet"
            registro = {"ano": ano, **transferir(url, destino), "arquivo": str(destino.relative_to(RAW)),
                        "baixado_em": agora.isoformat(timespec="seconds")}
            registrar(MANIFESTO, registro)
            total += registro["bytes"]
            print(f"{nome}: {registro['bytes'] / 1e6:.1f} MB, sha256 {registro['sha256'][:16]}")
    print(f"baixados nesta execução: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.isdigit()] or list(ANOS))
