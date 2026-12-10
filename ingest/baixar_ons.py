"""Baixa do ONS a geração horária por usina e a relação entre usinas e conjuntos, registrando cada arquivo no manifesto.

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
PORTAL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/"
BASE = PORTAL + "geracao_usina_2_ho/"
RELACAO = PORTAL + "usina_conjunto/RELACIONAMENTO_USINA_CONJUNTO.parquet"
# Manifesto a parte: a bronze da geracao le tudo o que estiver no outro.
MANIFESTO_CADASTRO = RAW / "manifest_cadastro.jsonl"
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


def baixados(manifesto: Path) -> dict[str, tuple[int, str]]:
    if not manifesto.exists():
        return {}
    registros = (json.loads(linha) for linha in manifesto.read_text(encoding="utf-8").splitlines())
    return {r["url"]: (r["bytes"], r["last_modified"]) for r in registros}


def baixar_se_mudou(url: str, manifesto: Path, ja: dict, extras: dict) -> int:
    nome = url.rsplit("/", 1)[1]
    if ja.get(url) == versao_na_origem(url):
        print(f"{nome}: sem mudança")
        return 0
    agora = datetime.now(timezone.utc)
    destino = RAW / Path(nome).stem / f"{agora:%Y%m%dT%H%M%SZ}.parquet"
    registro = {**extras, **transferir(url, destino), "arquivo": str(destino.relative_to(RAW)),
                "baixado_em": agora.isoformat(timespec="seconds")}
    registrar(manifesto, registro)
    print(f"{nome}: {registro['bytes'] / 1e6:.1f} MB, sha256 {registro['sha256'][:16]}")
    return registro["bytes"]


def main(anos: list[int]) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados(MANIFESTO)
    total = sum(baixar_se_mudou(BASE + nome, MANIFESTO, ja, {"ano": ano}) for ano in anos for nome in nomes(ano))
    total += baixar_se_mudou(RELACAO, MANIFESTO_CADASTRO, baixados(MANIFESTO_CADASTRO), {})
    print(f"baixados nesta execução: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.isdigit()] or list(ANOS))
