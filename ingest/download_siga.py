"""Downloads the ANEEL registry of generation projects (SIGA) to raw and records it in the manifest.

Source: ANEEL open data, ODbL license.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(ROOT))

from ingest.source import downloaded, download_if_changed

RAW = Path("/Volumes/workspace/inmet/raw/aneel")
MANIFEST = RAW / "manifest.jsonl"
URL = ("https://dadosabertos.aneel.gov.br/dataset/6d90b77c-c5f5-4d81-bdec-7bc619494bb9/resource/"
       "11ec447d-698d-4ab8-977f-b424d5deee6a/download/siga-empreendimentos-generation.csv")


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    download_if_changed(URL, RAW, MANIFEST, downloaded(MANIFEST), {})


if __name__ == "__main__":
    main()
