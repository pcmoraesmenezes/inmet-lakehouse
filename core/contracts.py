"""Reads the data contracts in contracts/<layer>.yaml and checks the structure of each one."""
from pathlib import Path

import yaml

FOLDER = Path(__file__).resolve().parent.parent / "contracts"
LAYERS = ("bronze", "silver", "gold")
TYPES = {"string", "int", "bigint", "double", "date", "timestamp", "boolean"}


def load_station_year(layer: str) -> dict[str, dict]:
    """Tables of the layer, by their full catalog name."""
    return yaml.safe_load((FOLDER / f"{layer}.yaml").read_text(encoding="utf-8"))["tables"]


def problems(table_name: str, contract: dict) -> list[str]:
    error_list = [f"{table_name}: column without {field}: {column}" for column in contract["columns"]
             for field in ("name", "type", "nullable") if field not in column]
    column_names = {c["name"]: c for c in contract["columns"] if "name" in c}
    if len(column_names) != len(contract["columns"]):
        error_list.append(f"{table_name}: repeated column")
    error_list += [f"{table_name}.{name}: type {c.get('type')} is unknown" for name, c in column_names.items() if c.get("type") not in TYPES]
    for name in contract.get("key", []) + ([contract["partition"]] if "partition" in contract else []):
        if name not in column_names:
            error_list.append(f"{table_name}: {name} is in the key or partition but not in the columns")
        elif column_names[name].get("nullable"):
            error_list.append(f"{table_name}.{name}: is in the key or partition and accepts null")
    if contract.get("freshness") == "manifest_years" and "year" not in column_names:
        error_list.append(f"{table_name}: freshness by manifest requires the year column")
    return error_list
