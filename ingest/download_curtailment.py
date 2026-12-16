"""Downloads wind and solar curtailment from ONS, one file per month, recording each one in the manifest.

A file unchanged at the source since the last download is skipped, so running again picks up what is missing.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(ROOT))

from ingest.source import baixados, download_if_changed

RAW = Path("/Volumes/workspace/inmet/raw/ons_corte")
MANIFEST = RAW / "manifest.jsonl"
PORTAL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/"
# The first month is the first one ONS publishes for each source.
SOURCES = {
    "eolica": ("restricao_coff_eolica_tm/RESTRICAO_COFF_EOLICA", (2021, 10)),
    "solar": ("restricao_coff_fotovoltaica_tm/RESTRICAO_COFF_FOTOVOLTAICA", (2024, 4)),
}
# Follows the end of the plant generation already loaded.
LAST_MONTH = (2024, 12)


def arquivos() -> list[tuple[str, int, str]]:
    return [(fonte, year, f"{PORTAL}{base}_{year}_{mes:02d}.parquet")
            for fonte, (base, primeiro) in SOURCES.items()
            for year in range(primeiro[0], LAST_MONTH[0] + 1)
            for mes in range(1, 13)
            if primeiro <= (year, mes) <= LAST_MONTH]


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados(MANIFEST)
    total = sum(download_if_changed(url, RAW, MANIFEST, ja, {"fonte": fonte, "year": year}) for fonte, year, url in arquivos())
    print(f"downloaded in this run: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
