"""Checks that Postgres, with the gold row rules, returns the same number of rows as the lake for each query.

Usage: PG_DB=inmet_br_tuned python -m drills.parity benchmarks/results/lakehouse_MG.json benchmarks/results/lakehouse_BR.json
Exits with code 1 if any query differs.
"""
import json
import sys
from pathlib import Path

from benchmarks.queries import read_suite, build_query
from core.contracts import load_station_year
from analysis.stations_outside_state import outside_state
from warehouse.connection import open_connection
from core.transform import MEASURE_COLUMNS


def gold_origin(outside: list[tuple[str, int]]) -> str:
    # Same order as silver: null the radiation above the limit and only then drop the row with no measure.
    # Gold also removes the station-year outside its state (docs/adr/001-border-tolerance.md).
    limit = load_station_year("silver")["workspace.silver.measurement"]["rules"]["radiacao_max_kjm2"]
    column_names = [f"CASE WHEN {c} <= {limit} THEN {c} END AS {c}" if c == "radiation_kj_m2" else c for c in MEASURE_COLUMNS]
    exclude = ", ".join(f"('{station_code}', {year})" for station_code, year in outside)
    return (f"(SELECT * FROM (SELECT station_code, observed_at_utc, {', '.join(column_names)} FROM dw.measurement"
            f" WHERE (station_code, EXTRACT(YEAR FROM observed_at_utc)::int) NOT IN ({exclude})) t"
            f" WHERE num_nonnulls({', '.join(MEASURE_COLUMNS)}) > 0) m"
            " JOIN dw.station e ON e.station_code = m.station_code")


def main() -> int:
    lake = [json.loads(Path(path).read_text()) for path in sys.argv[1:]]
    outside = [(station_code, year) for (_, station_code, _), years in outside_state().items() for year, _ in years]
    origin = gold_origin(outside)
    differences = 0
    with open_connection(autocommit=True) as con, con.cursor() as cur:
        for measure in lake:
            for q, query in read_suite().items():
                sql = build_query(query["sql"], "postgres", measure["scope"], measure["year"], origin=origin)
                cur.execute(f"SELECT count(*) FROM ({sql}) x")
                postgres, in_lake = cur.fetchone()[0], measure["consultas"][q]["rows"]
                differences += postgres != in_lake
                print(f"{measure['scope']} {q}: postgres {postgres}, lake {in_lake}, "
                      f"{'IGUAL' if postgres == in_lake else 'DIVERGE'}", flush=True)
    print(f"{len(outside)} station-years outside their state excluded; {differences} difference(s)")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(main())
