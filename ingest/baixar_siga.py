"""Baixa o cadastro de empreendimentos de geração da ANEEL (SIGA) para o raw e registra no manifesto.

Fonte: dados abertos da ANEEL, licença ODbL.
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from ingest.origem import baixados, baixar_se_mudou

RAW = Path("/Volumes/workspace/inmet/raw/aneel")
MANIFESTO = RAW / "manifest.jsonl"
URL = ("https://dadosabertos.aneel.gov.br/dataset/6d90b77c-c5f5-4d81-bdec-7bc619494bb9/resource/"
       "11ec447d-698d-4ab8-977f-b424d5deee6a/download/siga-empreendimentos-geracao.csv")


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    baixar_se_mudou(URL, RAW, MANIFESTO, baixados(MANIFESTO), {})


if __name__ == "__main__":
    main()
