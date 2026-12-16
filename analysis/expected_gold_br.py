"""Expected values of the national silver and gold, counted from the zips: rows per year and dimension rows.

Silver: rows with at least one valid measure, from any station. Gold: those whose station passes geo.na_uf.
Usage: python3 -m analysis.expected_gold_br
"""
import json
from pathlib import Path

import pandas as pd

from core import geo
from core import dimension
from core.source_files import read_from_zip
from core.transform import MEASURE_COLUMNS, decimal

OUTPUT = Path(__file__).resolve().parent / "expected_gold_br.json"
RADIATION_LIMIT_KJ_M2 = 5000
RADIATION = MEASURE_COLUMNS.index("radiation_kj_m2")
YEARS = range(2016, 2026)


def has_measure(row: list[str]) -> bool:
    for i, text in enumerate(row[2:2 + len(MEASURE_COLUMNS)]):
        if text in ("", "-9999"):
            continue
        try:
            value = float(text.replace(",", "."))
        except ValueError:
            continue
        if i == RADIATION and value > RADIATION_LIMIT_KJ_M2:
            continue
        return True
    return False


def main() -> None:
    outlines = geo.load_outlines()
    stations, by_year = [], {}
    for year in YEARS:
        silver = fact = mg_fact = 0
        for _, (metadata, data_rows) in read_from_zip(year):
            region, state, name, station_code, lat, lon, alt, _ = metadata
            lat, lon = decimal(lat), decimal(lon)
            in_state = lat is not None and lon is not None and state in outlines and geo.is_in_state(lon, lat, outlines[state])
            rows = sum(1 for l in data_rows if has_measure(l))
            silver += rows
            if in_state:
                fact += rows
                mg_fact += rows if state == "MG" else 0
                stations.append(dict(station_code=station_code, year=year, name=name, state=state, region=region, lat=lat, lon=lon,
                                     alt=decimal(alt), founded_on=None))
        by_year[year] = {"silver": silver, "fact": fact, "mg_fact": mg_fact}
        print(f"{year}: silver {silver}, fact {fact}, MG fact {mg_fact}", flush=True)
    dim = dimension.build_versions(pd.DataFrame(stations))
    summary = {"rows": len(dim), "stations": int(dim.station_code.nunique()), "mg_rows": int((dim.state == "MG").sum()),
              "stations_with_more_than_one_version": int((dim.groupby("station_code").size() > 1).sum())}
    OUTPUT.write_text(json.dumps({"by_year": by_year, "dimension_table": summary}, indent=1) + "\n", encoding="utf-8")
    print(f"total: silver {sum(v['silver'] for v in by_year.values())}, fact {sum(v['fact'] for v in by_year.values())}, "
          f"MG fact {sum(v['mg_fact'] for v in by_year.values())}")
    print(f"dimension: {summary}")


if __name__ == "__main__":
    main()
