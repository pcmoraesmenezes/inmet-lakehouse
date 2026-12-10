"""Baixa do ONS a geração horária por usina e a relação entre usinas e conjuntos, registrando cada arquivo no manifesto.

Arquivo que não mudou na origem desde o último download é pulado, então rodar de novo retoma o que faltou.
Anos passados como argumento limitam o download.
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from ingest.origem import baixados, baixar_se_mudou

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


def main(anos: list[int]) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados(MANIFESTO)
    total = sum(baixar_se_mudou(BASE + nome, RAW, MANIFESTO, ja, {"ano": ano}) for ano in anos for nome in nomes(ano))
    total += baixar_se_mudou(RELACAO, RAW, MANIFESTO_CADASTRO, baixados(MANIFESTO_CADASTRO), {})
    print(f"baixados nesta execução: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.isdigit()] or list(ANOS))
