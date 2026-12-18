"""Baseline forecast on 2024: a tree model against repeating the same hour of yesterday."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F
from sklearn.ensemble import HistGradientBoostingRegressor

from core.forecast import mean_error

FEATURES = "workspace.gold.forecast_features"
TRAIN_YEARS = (2022, 2023)
TEST_YEAR = 2024
TRAIN_ROWS = 1_000_000
SEED = 42
NO_WEATHER = ["hour", "month", "generation_24h", "generation_48h", "generation_168h", "mean_7_days", "limit_24h"]
WEATHER = {"EOLIELÉTRICA": "wind_24h", "FOTOVOLTAICA": "radiation_24h"}
COLUMNS = ["target", "unit", *NO_WEATHER]

spark = SparkSession.builder.getOrCreate()


def of_type(plant_type: str):
    return spark.table(FEATURES).filter((F.col("plant_type") == plant_type) & F.col("generation_24h").isNotNull())


def training(plant_type: str):
    # An hour with curtailment is left out; an hour where curtailment is unknown stays, as there is no way to tell.
    frame = of_type(plant_type).filter(F.col("year").isin(*TRAIN_YEARS) & (F.coalesce("limit_at_target", F.lit(0)) == 0))
    total = frame.count()
    if total > TRAIN_ROWS:
        frame = frame.sample(fraction=TRAIN_ROWS / total, seed=SEED)
    return frame.select(*COLUMNS, WEATHER[plant_type]).toPandas()


def test_set(plant_type: str):
    # Only hours known to be free of curtailment enter the test.
    return (of_type(plant_type).filter((F.col("year") == TEST_YEAR) & (F.col("limit_at_target") == 0))
            .select(*COLUMNS, WEATHER[plant_type]).toPandas())


def evaluate(plant_type: str):
    past, future = training(plant_type), test_set(plant_type)
    variants = {"model": [*NO_WEATHER, WEATHER[plant_type]], "model_without_weather": NO_WEATHER}
    for name, features in variants.items():
        model = HistGradientBoostingRegressor(loss="absolute_error", max_iter=200, random_state=SEED)
        model.fit(past[features].astype(float), past.target)
        future[name] = model.predict(future[features].astype(float)).clip(min=0)
    future = future.rename(columns={"generation_24h": "same_hour_yesterday"})
    print(f"\n{plant_type}: training with {len(past)} hours, test with {future.unit.nunique()} plants or groups")
    result = mean_error(future, ["same_hour_yesterday", "mean_7_days", *variants])
    print(result.to_string(index=False))
    return result


def main() -> None:
    for plant_type in WEATHER:
        evaluate(plant_type)


if __name__ == "__main__":
    main()
