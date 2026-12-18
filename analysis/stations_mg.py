"""Compares, by station code, which MG stations exist in each year."""
import re
from pathlib import Path

MG_CSV_DIR = Path(__file__).resolve().parent.parent / "work" / "csv_mg"
FILE_NAME = re.compile(r"INMET_\w+_MG_(?P<station_code>[A-Z]\d+)_(?P<name>.+)_(?P<start_text>\d\d-\d\d-\d{4})_A_(?P<end>\d\d-\d\d-\d{4})\.CSV", re.I)


def read() -> tuple[dict[str, dict[int, tuple[str, str]]], dict[str, set[str]]]:
    by_code: dict[str, dict[int, tuple[str, str]]] = {}
    names: dict[str, set[str]] = {}
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        year = int(pasta.name)
        for file_path in pasta.glob("*"):
            m = FILE_NAME.fullmatch(file_path.name)
            if not m:
                print("name outside the pattern:", year, file_path.name)
                continue
            by_code.setdefault(m["station_code"], {})[year] = (m["start_text"], m["end"])
            names.setdefault(m["station_code"], set()).add(m["name"])
    return by_code, names


def main() -> None:
    by_code, names = read()
    years = sorted({a for v in by_code.values() for a in v})
    print("stations distinct_plants:", len(by_code))
    print("per year:", {a: sum(a in v for v in by_code.values()) for a in years})
    print("\ntimeline (x = has a file)  " + " ".join(str(a)[2:] for a in years))
    irregular = []
    for station_code in sorted(by_code, key=lambda c: (min(by_code[c]), c)):
        presence = by_code[station_code]
        marker = " ".join(" x" if a in presence else " ." for a in years)
        gap = any(a not in presence for a in range(min(presence), max(presence) + 1))
        if len(presence) < len(years):
            print(f"{station_code:5} {sorted(names[station_code])[0][:22]:22} {marker}{'  VOLTA' if gap else ''}")
        for a, (start_text, end) in presence.items():
            if start_text != f"01-01-{a}" or end != f"31-12-{a}":
                irregular.append((station_code, a, start_text, end))
    print("\ncoverage different from a full year:", len(irregular), "files")
    for r in irregular[:12]:
        print("  ", r)
    print("\ncodes with more than one name:", {c: sorted(n) for c, n in names.items() if len(n) > 1})


if __name__ == "__main__":
    main()
