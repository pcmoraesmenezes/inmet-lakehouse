"""Expected gold computed from the local CSV files: dimension and fact rows per year, to compare with Databricks."""
import numpy as np
import pandas as pd

from core import geo
from core import dimension
from core.source_files import CODE_AND_NAME_IN_FILE, MG_CSV_DIR, read_raw
from core.transform import MEASURE_COLUMNS, decimal

RADIATION_LIMIT_KJ_M2 = 5000


def stations_in_mg() -> pd.DataFrame:
    rings = geo.load_outline()
    rows = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for file_path in sorted(pasta.glob("*.CSV")):
            region, state, _, _, lat, lon, alt, _ = read_raw(file_path)[0]
            name = CODE_AND_NAME_IN_FILE.fullmatch(file_path.name)
            lat, lon = decimal(lat), decimal(lon)
            em_mg = lat is not None and lon is not None and geo.inside(lon, lat, rings)
            rows.append(dict(station_code=name["station_code"], year=int(pasta.name), name=name["name"], state=state, region=region, lat=lat,
                               lon=lon, alt=decimal(alt), founded_on=None, em_mg=em_mg, source_file=file_path))
    return pd.DataFrame(rows)


def silver_rows(source_file) -> int:
    df = pd.read_csv(source_file, sep=";", skiprows=9, header=None, dtype=str, encoding="latin-1",
                     keep_default_na=False, usecols=range(2, 19))
    df.columns = MEASURE_COLUMNS
    numbers = df.mask(df.isin(["", "-9999"])).apply(lambda s: pd.to_numeric(s.str.replace(",", "."), errors="coerce"))
    numbers.loc[numbers["radiation_kj_m2"] > RADIATION_LIMIT_KJ_M2, "radiation_kj_m2"] = np.nan
    return int(numbers.notna().any(axis=1).sum())


def main() -> None:
    station_frame = stations_in_mg()
    dim = dimension.build_versions(station_frame[station_frame.em_mg])
    versions = dim.groupby("station_code").size()
    print(f"dim_station: {len(dim)} rows, {dim.station_code.nunique()} stations, {int((versions > 1).sum())} with more than one version "
          f"(limits_of {dimension.POSITION_LIMIT_M} m e {dimension.ALTITUDE_LIMIT_M} m)")
    by_year = station_frame[station_frame.em_mg].groupby("year").source_file.apply(lambda file_paths: sum(silver_rows(a) for a in file_paths))
    print("expected fact per year:", {int(a): int(n) for a, n in by_year.items()}, "| total:", int(by_year.sum()))


if __name__ == "__main__":
    main()
