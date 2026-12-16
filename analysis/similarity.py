"""How alike two INMET stations are as distance grows, without the daily and seasonal cycle.

Reads the tuned Postgres. Usage: PG_DB=inmet_br_tuned uv run --group analysis --env-file .env python -m analysis.similarity
"""
import io
import json
from pathlib import Path

import numpy as np
import pandas as pd

from core.proximity import distances_km

YEAR = 2024
KM_BANDS = [0, 25, 50, 75, 100, 150, 200]
COMMON_HOURS = 2000
COMMON_DAYS = 180
OUTPUT = Path(__file__).resolve().parent.parent / "benchmarks" / "results" / f"station_similarity_{YEAR}.json"


def without_cycle(frame: pd.DataFrame) -> pd.DataFrame:
    """Removes the mean of each station per month and hour: what is left is the weather of that day."""
    return frame - frame.groupby([frame.index.month, frame.index.hour]).transform("mean")


def by_date(frame: pd.DataFrame, min_hours: int) -> pd.DataFrame:
    days = frame.groupby(frame.index.normalize())
    mean_of = days.mean().where(days.count() >= min_hours)
    return mean_of - mean_of.groupby(mean_of.index.month).transform("mean")


def by_band(correlation: pd.DataFrame, locations: pd.DataFrame) -> list[dict]:
    codes = correlation.columns
    lat, lon = locations.lat[codes].to_numpy(float), locations.lon[codes].to_numpy(float)
    matrix = correlation.to_numpy()
    pairs = [(distances_km(lat[i], lon[i], lat[i + 1:], lon[i + 1:]), matrix[i, i + 1:]) for i in range(len(codes) - 1)]
    km = np.concatenate([p[0] for p in pairs])
    r = np.concatenate([p[1] for p in pairs])
    result = []
    for since, until in zip(KM_BANDS, KM_BANDS[1:]):
        in_range_rule = r[(km > since) & (km <= until) & ~np.isnan(r)]
        if len(in_range_rule):
            result.append({"from_km": since, "up_to_km": until, "pairs": int(len(in_range_rule)),
                              "median_value": round(float(np.median(in_range_rule)), 2),
                              "low_quartile": round(float(np.quantile(in_range_rule, 0.25)), 2)})
    return result


def read(query: str) -> pd.DataFrame:
    from warehouse import connection

    text = io.BytesIO()
    with connection.open_connection() as database, database.cursor().copy(f"COPY ({query}) TO STDOUT WITH CSV HEADER") as copy_stream:
        for chunk in copy_stream:
            text.write(chunk)
    text.seek(0)
    return pd.read_csv(text)


def main() -> None:
    measurements = read("SELECT station_code, observed_at_utc, wind_speed_ms, radiation_kj_m2 FROM dw.measurement "
                   f"WHERE observed_at_utc >= '{YEAR}-01-01' AND observed_at_utc < '{YEAR + 1}-01-01'")
    measurements["observed_at_utc"] = pd.to_datetime(measurements.observed_at_utc)
    locations = read("SELECT station_code, latitude AS lat, longitude AS lon FROM dw.station").set_index("station_code")

    result = {"year": YEAR}
    # Daytime radiation only: the zeroed night would make every pair look alike.
    radiation = measurements.radiation_kj_m2.where((measurements.radiation_kj_m2 > 0) & (measurements.radiation_kj_m2 <= 5000))
    for name, value_list, hours_of_day in (("vento", measurements.wind_speed_ms, 18), ("radiation", radiation, 10)):
        frame = (measurements.assign(value=value_list)
                  .pivot(index="observed_at_utc", columns="station_code", values="value").astype("float32"))
        frame = frame.loc[:, frame.count() >= COMMON_HOURS]
        frame = frame[frame.columns.intersection(locations.index)]
        result[name] = {
            "stations": int(frame.shape[1]),
            "hour": by_band(without_cycle(frame).corr(min_periods=COMMON_HOURS), locations),
            "day": by_band(by_date(frame, hours_of_day).corr(min_periods=COMMON_DAYS), locations),
        }
        for scale in ("hour", "day"):
            print(f"{name}, correlation by {scale}, {result[name]['stations']} stations")
            print(pd.DataFrame(result[name][scale]).to_string(index=False), flush=True)
    OUTPUT.write_text(json.dumps(result, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
