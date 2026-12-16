"""Baixa do ONS a geração horária por usina e a relação entre usinas e conjuntos, registrando cada arquivo no manifesto.

Arquivo que não mudou na origem desde o último download é pulado, então rodar de novo retoma o que faltou.
Anos passados como argumento limitam o download.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(ROOT))

from ingest.source import baixados, download_if_changed

RAW = Path("/Volumes/workspace/inmet/raw/ons")
MANIFEST = RAW / "manifest.jsonl"
PORTAL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/"
BASE = PORTAL + "geracao_usina_2_ho/"
RELATIONSHIP_URL = PORTAL + "usina_conjunto/RELACIONAMENTO_USINA_CONJUNTO.parquet"
# Manifesto a parte: a bronze da geracao le tudo o que estiver no outro.
REGISTRY_MANIFEST = RAW / "manifest_cadastro.jsonl"
YEARS = range(2016, 2025)
# A partir deste ano o ONS publica um arquivo por mês.
FIRST_MONTHLY_YEAR = 2022


def nomes(year: int) -> list[str]:
    if year < FIRST_MONTHLY_YEAR:
        return [f"GERACAO_USINA-2_{year}.parquet"]
    return [f"GERACAO_USINA-2_{year}_{mes:02d}.parquet" for mes in range(1, 13)]


def main(anos: list[int]) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados(MANIFEST)
    total = sum(download_if_changed(BASE + name, RAW, MANIFEST, ja, {"year": year}) for year in anos for name in nomes(year))
    total += download_if_changed(RELATIONSHIP_URL, RAW, REGISTRY_MANIFEST, baixados(REGISTRY_MANIFEST), {})
    print(f"baixados nesta execução: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.isdigit()] or list(YEARS))
