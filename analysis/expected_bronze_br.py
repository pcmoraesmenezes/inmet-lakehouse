"""Expected values of the national bronze: CSV files and non empty lines per year and state, counted from the zips.

Bronze keeps every text line of every CSV, so the expected value is the number of non empty lines.
Usage: python3 analysis/expected_bronze_br.py
"""
import json
import re
from collections import defaultdict
from pathlib import Path
import zipfile

from core.source_files import RAW

ROOT = Path(__file__).resolve().parent.parent
OUTPUT = Path(__file__).resolve().parent / "expected_bronze_br.json"
FILE_NAME = re.compile(r"^INMET_[A-Z]+_(?P<state>[A-Z]{2})_[A-Z]\d+_", re.I)
LINE_BREAK = re.compile(rb"\r\n|\n|\r")


def count_year(zip_file: Path) -> tuple[dict, list[str]]:
    by_state: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    outside = []
    with zipfile.ZipFile(zip_file) as z:
        for member in z.infolist():
            name = Path(member.filename).name
            if member.is_dir() or not name.upper().endswith(".CSV"):
                continue
            house = FILE_NAME.match(name)
            if not house:
                outside.append(name)
                continue
            rows = sum(1 for l in LINE_BREAK.split(z.read(member)) if l.strip())
            counts = by_state[house["state"].upper()]
            counts[0] += 1
            counts[1] += rows
    return dict(by_state), outside


def summarize(by_state: dict) -> dict:
    return {"csv": sum(c for c, _ in by_state.values()),
            "rows": sum(l for _, l in by_state.values()),
            "by_state": {state: {"csv": c, "rows": l} for state, (c, l) in sorted(by_state.items())}}


def main() -> None:
    expected_values, off_pattern = {}, []
    for record in (json.loads(l) for l in (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()):
        by_state, outside = count_year(RAW / record["source_file"])
        off_pattern += outside
        expected_values[record["year"]] = summarize(by_state)
        print(f"{record['year']}: {expected_values[record['year']]['csv']} CSV, {expected_values[record['year']]['rows']} rows, "
              f"MG {by_state.get('MG', [0, 0])[0]} CSV and {by_state.get('MG', [0, 0])[1]} rows", flush=True)
    OUTPUT.write_text(json.dumps(expected_values, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"total: {sum(g['csv'] for g in expected_values.values())} CSV, {sum(g['rows'] for g in expected_values.values())} rows, "
          f"MG {sum(g['by_state']['MG']['rows'] for g in expected_values.values())} rows")
    print(f"outside the name pattern: {len(off_pattern)} {off_pattern[:5]}")


if __name__ == "__main__":
    main()
