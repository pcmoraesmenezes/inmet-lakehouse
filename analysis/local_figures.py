"""The same bronze analysis computed with pandas on the local CSV files, to test the figures and build expected values."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from analysis import figures
from core.source_files import MG_CSV_DIR, read_raw
from core.transform import decimal

OUTPUT = MG_CSV_DIR.parent / "local_figures"
MEASURE_COLUMNS = figures.MEASURES


def stations() -> pd.DataFrame:
    rows = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for file_path in sorted(pasta.glob("*.CSV")):
            _, _, _, _, lat, lon, alt, _ = read_raw(file_path)[0]
            file_name_of = figures.CODE_AND_NAME_IN_FILE.fullmatch(file_path.name)
            rows.append(dict(source_file=file_path.name, year=int(pasta.name), station_code=file_name_of["station_code"], name=file_name_of["name"],
                               lat=decimal(lat), lon=decimal(lon), alt=decimal(alt)))
    return pd.DataFrame(rows)


def read_measures(file_path: Path) -> pd.DataFrame:
    return pd.read_csv(file_path, sep=";", skiprows=9, header=None, dtype=str, encoding="latin-1",
                       keep_default_na=False, usecols=range(1, 19))


def numeric(column: pd.Series) -> pd.Series:
    return pd.to_numeric(column.mask(column.isin(["", "-9999"])).str.replace(",", "."), errors="coerce")


def aggregates() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    missing, bands, temp = [], [], []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        year = int(pasta.name)
        value_list = {c: [] for c in MEASURE_COLUMNS}
        rows, missing_count = 0, np.zeros(len(MEASURE_COLUMNS), dtype=int)
        day, night, day_radiation, night_radiation = 0, 0, 0, 0
        for file_path in sorted(pasta.glob("*.CSV")):
            df = read_measures(file_path)
            hour = df.pop(1).str.extract(r"(\d{2})")[0].astype(int)
            by_day = hour.between(*figures.DAY_HOURS_UTC).to_numpy()
            by_night = ((hour >= figures.NIGHT_HOURS_UTC[0]) | (hour <= figures.NIGHT_HOURS_UTC[1])).to_numpy()
            df.columns = MEASURE_COLUMNS
            rows += len(df)
            missing_count += df.isin(["", "-9999"]).sum().to_numpy()
            without_radiation = df["c06"].isin(["", "-9999"]).to_numpy()
            day += int(by_day.sum())
            night += int(by_night.sum())
            day_radiation += int((without_radiation & by_day).sum())
            night_radiation += int((without_radiation & by_night).sum())
            numbers = {c: numeric(df[c]) for c in MEASURE_COLUMNS}
            for c in MEASURE_COLUMNS:
                value_list[c].append(numbers[c].dropna().to_numpy())
            t = numbers["c07"]
            temp.append(dict(source_file=file_path.name, year=year, mean_temperature=t.mean(), coverage=t.notna().mean()))
        for c, f in zip(MEASURE_COLUMNS, missing_count):
            if c == "c06":
                missing.append(dict(year=year, variable="c06", rows=day, missing=day_radiation))
                missing.append(dict(year=year, variable="c06n", rows=night, missing=night_radiation))
            else:
                missing.append(dict(year=year, variable=c, rows=rows, missing=int(f)))
            v = np.concatenate(value_list[c])
            if v.size == 0:
                print(f"no valid value at all: {figures.LABELS[c]} in {year}")
                bands.append(dict(year=year, variable=c, minimum=np.nan, p01=np.nan, median_value=np.nan, p99=np.nan, maximum=np.nan))
                continue
            p01, median_value, p99 = np.quantile(v, [0.01, 0.5, 0.99])
            bands.append(dict(year=year, variable=c, minimum=v.min(), p01=p01, median_value=median_value, p99=p99, maximum=v.max()))
    return pd.DataFrame(missing), pd.DataFrame(bands), pd.DataFrame(temp)


def main() -> None:
    OUTPUT.mkdir(exist_ok=True)
    station_frame = stations()
    missing, bands, temp = aggregates()
    temp = temp.merge(station_frame[["source_file", "station_code", "alt"]], on="source_file")
    print("expected, % of cells without a measure in the 16 measures other than radiation:", figures.expected_missing(missing))
    print("1.", figures.figure_positions(station_frame, str(OUTPUT / "1_posicoes.png")))
    print("2.", figures.figure_displacements(station_frame, str(OUTPUT / "2_deslocamentos.png")))
    print("3.", figures.figure_missing(missing, str(OUTPUT / "3_ausentes.png")))
    print("4.", figures.figure_typical_values(bands, str(OUTPUT / "4_valores_tipicos.png")))
    print("5.", figures.figure_altitude_temperature(temp, str(OUTPUT / "5_altitude_temperatura.png")))
    bands.to_csv(OUTPUT / "bands.csv", index=False)


if __name__ == "__main__":
    sys.exit(main())
