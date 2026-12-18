"""Downloads what changed at the sources (INMET, ONS generation and curtailment, SIGA) into the volume."""
import sys
from datetime import date
from pathlib import Path

FOLDER = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(FOLDER.parents[1]))

from ingest import download_curtailment, download_inmet, download_ons, download_siga

if __name__ == "__main__":
    inmet = download_inmet.main(list(range(download_inmet.FIRST_YEAR, date.today().year + 1)))
    download_ons.main(list(download_ons.YEARS))
    download_curtailment.main()
    download_siga.main()
    print(f"INMET downloaded in this run: {inmet / 1e6:.1f} MB")
