"""Downloads hourly generation per plant and the plant to group relationship from ONS, recording each file in the manifest.

A file unchanged at the source since the last download is skipped, so running again picks up what is missing.
Years passed as arguments limit the download.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(ROOT))

from ingest.source import downloaded, download_if_changed

RAW = Path("/Volumes/workspace/inmet/raw/ons")
MANIFEST = RAW / "manifest.jsonl"
PORTAL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/"
BASE = PORTAL + "geracao_usina_2_ho/"
RELATIONSHIP_URL = PORTAL + "usina_conjunto/RELACIONAMENTO_USINA_CONJUNTO.parquet"
# Separate manifest: the generation bronze reads everything listed in the other one.
REGISTRY_MANIFEST = RAW / "manifest_registry.jsonl"
YEARS = range(2016, 2025)
# From this year on ONS publishes one file per month.
FIRST_MONTHLY_YEAR = 2022


def names(year: int) -> list[str]:
    if year < FIRST_MONTHLY_YEAR:
        return [f"GERACAO_USINA-2_{year}.parquet"]
    return [f"GERACAO_USINA-2_{year}_{month:02d}.parquet" for month in range(1, 13)]


def main(years: list[int]) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    already = downloaded(MANIFEST)
    total = sum(download_if_changed(BASE + name, RAW, MANIFEST, already, {"year": year}) for year in years for name in names(year))
    total += download_if_changed(RELATIONSHIP_URL, RAW, REGISTRY_MANIFEST, downloaded(REGISTRY_MANIFEST), {})
    print(f"downloaded in this run: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.isdigit()] or list(YEARS))
