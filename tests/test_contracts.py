from core.contracts import LAYERS, load_station_year, problems
from core.transform import MEASURE_COLUMNS

MEASUREMENTS = {"silver": "workspace.silver.measurement", "gold": "workspace.gold.fact_measurement_hourly"}


def test_contracts_are_well_formed():
    error_list = [error for layer in LAYERS for table_name, contract in load_station_year(layer).items() for error in problems(table_name, contract)]
    assert error_list == []


def test_silver_and_gold_measures_match_the_etl_with_the_same_unit():
    units = {}
    for layer, table_name in MEASUREMENTS.items():
        column_names = {c["name"]: c for c in load_station_year(layer)[table_name]["columns"]}
        assert [n for n in column_names if n in MEASURE_COLUMNS] == MEASURE_COLUMNS
        assert all(column_names[n]["nullable"] and column_names[n].get("unit") for n in MEASURE_COLUMNS)
        units[layer] = {n: column_names[n]["unit"] for n in MEASURE_COLUMNS}
    assert units["silver"] == units["gold"]


def test_nullable_key_is_reported():
    contract = {"key": ["station_code"], "columns": [{"name": "station_code", "type": "string", "nullable": True}]}
    assert problems("t", contract) == ["t.station_code: is in the key or partition and accepts null"]
