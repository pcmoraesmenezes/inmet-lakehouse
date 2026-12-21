"""Downloads the yearly INMET zips to raw and records each download in the manifest.

A year unchanged at the source since the last download is skipped, and a year not published yet is left out.
"""
import os
import sys
import urllib.error
from datetime import date
from pathlib import Path

from ingest.source import download_if_changed, downloaded

RAW = Path(os.environ.get("INMET_RAW", "/Volumes/workspace/inmet/raw"))
MANIFEST = RAW / "manifest.jsonl"
URL = "https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip"
FIRST_YEAR = 2016


def main(years: list[int]) -> int:
    RAW.mkdir(parents=True, exist_ok=True)
    already, total = downloaded(MANIFEST), 0
    for year in years:
        try:
            total += download_if_changed(URL.format(year=year), RAW, MANIFEST, already, {"year": year}, folder="zips")
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            print(f"{year}: not published")
    return total


if __name__ == "__main__":
    given = [int(a) for a in sys.argv[1:] if a.isdigit()]
    main(given or list(range(FIRST_YEAR, date.today().year + 1)))
