"""Exploratory analysis of the MG CSV structure: schema, formats, missing values, key and coverage, fixing nothing."""
import json
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MG_CSV_DIR = ROOT / "work" / "csv_mg"
OUTPUT = ROOT / "work" / "eda_schema.json"
FILE_NAME = re.compile(r"INMET_\w+_MG_(?P<station_code>[A-Z]\d+)_.+_(?P<start_text>\d\d-\d\d-\d{4})_A_(?P<end>\d\d-\d\d-\d{4})\.CSV", re.I)
ISO_DATE = re.compile(r"\d{4}-\d\d-\d\d")
SLASH_DATE = re.compile(r"\d{4}/\d\d/\d\d")
COLON_TIME = re.compile(r"\d\d:\d\d")
UTC_TIME = re.compile(r"\d{4} UTC")


def strip_accents(text: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", text) if unicodedata.category(c) != "Mn").upper()


def as_number(text: str) -> float | None:
    try:
        return float(text.replace(",", "."))
    except ValueError:
        return None


def days(start_text: str, end: str) -> int:
    d, m, a = (int(x) for x in start_text.split("-"))
    d2, m2, x0 = (int(x) for x in end.split("-"))
    return (date(x0, m2, d2) - date(a, m, d)).days + 1


def date_type(v: str) -> str:
    return "iso" if ISO_DATE.fullmatch(v) else "bar" if SLASH_DATE.fullmatch(v) else "other"


def time_type(v: str) -> str:
    return "hh:mm" if COLON_TIME.fullmatch(v) else "hhmm UTC" if UTC_TIME.fullmatch(v) else "other"


def normalized_key(calendar_date: str, hour: str) -> str:
    return calendar_date.replace("/", "-") + " " + hour.replace(":", "").replace(" UTC", "")


def read_file(path: Path, year: int) -> dict:
    raw_data = path.read_bytes()
    try:
        text, encoding_name = raw_data.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        text, encoding_name = raw_data.decode("latin-1"), "latin-1"
    rows = text.splitlines()
    idx = next(i for i, l in enumerate(rows) if "PRECIPITA" in strip_accents(l))
    meta_info = [(l.split(";", 1) + [""])[:2] for l in rows[:idx]]
    header = rows[idx].split(";")
    data_rows = [l for l in rows[idx + 1:] if l.strip()]
    m = FILE_NAME.fullmatch(path.name)
    metadata_fields = {strip_accents(k).strip(): v.strip() for k, v in meta_info}
    record = {
        "year": year, "source_file": path.name, "station_code": m["station_code"], "encoding_name": encoding_name,
        "crlf": b"\r\n" in raw_data, "metadata_size": idx, "metadata_labels": [k for k, _ in meta_info],
        "column_names": header, "n_columns": len(header), "rows": len(data_rows),
        "esperadas": days(m["start_text"], m["end"]) * 24,
        "header_code": metadata_fields.get("CODIGO (WMO):"),
        "lat": as_number(metadata_fields.get("LATITUDE:", "")), "lon": as_number(metadata_fields.get("LONGITUDE:", "")),
        "alt": as_number(metadata_fields.get("ALTITUDE:", "")),
    }
    dates, hours, keys_list = Counter(), Counter(), Counter()
    missing = Counter()
    non_numeric: Counter = Counter()
    decimal_point = 0
    misaligned = 0
    by_column: dict[int, Counter] = defaultdict(Counter)
    for row in data_rows:
        fields = row.split(";")
        if len(fields) != len(header):
            misaligned += 1
            continue
        dates[date_type(fields[0])] += 1
        hours[time_type(fields[1])] += 1
        keys_list[normalized_key(fields[0], fields[1])] += 1
        for i, v in enumerate(fields[2:-1], start=2):
            if v == "":
                token_kind = "empty"
            elif v == "-9999":
                token_kind = "-9999"
            elif as_number(v) is None:
                token_kind = "text"
                non_numeric[v] += 1
            else:
                token_kind = "number"
                if "." in v:
                    decimal_point += 1
            by_column[i][token_kind] += 1
            missing[token_kind] += 1
    record.update({
        "dates": dict(dates), "hours": dict(hours), "duplicated": sum(c - 1 for c in keys_list.values() if c > 1),
        "misaligned": misaligned, "celulas": dict(missing), "non_numeric": dict(non_numeric),
        "decimal_point": decimal_point,
        "by_column": {str(i): dict(c) for i, c in by_column.items()},
    })
    return record


def summary(records: list[dict]) -> None:
    years = sorted({r["year"] for r in records})
    print(f"files: {len(records)}, years: {years[0]}-{years[-1]}\n")

    print("1. TABLE (per year: encoding, CRLF, metadata lines, columns)")
    for a in years:
        rs = [r for r in records if r["year"] == a]
        print(f"  {a}: {dict(Counter(r['encoding_name'] for r in rs))} crlf={sum(r['crlf'] for r in rs)}/{len(rs)} "
              f"meta_info={sorted({r['metadata_size'] for r in rs})} column_names={sorted({r['n_columns'] for r in rs})}")

    print("\n2. SCHEMA (header signature: raw and without accents or case)")
    raw_versions: dict[tuple, set] = defaultdict(set)
    norm: dict[tuple, set] = defaultdict(set)
    for r in records:
        raw_versions[tuple(r["column_names"])].add(r["year"])
        norm[tuple(strip_accents(c) for c in r["column_names"])].add(r["year"])
    print(f"  raw versions: {len(raw_versions)}; versions after removing accents and case: {len(norm)}")
    for i, (sig, an) in enumerate(sorted(raw_versions.items(), key=lambda kv: min(kv[1])), 1):
        print(f"  raw {i}: years {sorted(an)}")
    base = sorted(norm.items(), key=lambda kv: -len(kv[1]))[0][0]
    for sig, an in norm.items():
        if sig != base:
            difference = [(a, b) for a, b in zip(base, sig) if a != b]
            print(f"  normalised differs in {sorted(an)}: {difference[:4]}")
    print("  metadata labels per year:", {a: sorted({tuple(r['metadata_labels'][:1] + r['metadata_labels'][-1:]) for r in records if r['year'] == a}) for a in years[:1] + years[-1:]})

    print("\n3. FORMAT per year (date / time / rows with a decimal point)")
    for a in years:
        rs = [r for r in records if r["year"] == a]
        d = sum((Counter(r["dates"]) for r in rs), Counter())
        h = sum((Counter(r["hours"]) for r in rs), Counter())
        print(f"  {a}: date {dict(d)} hour {dict(h)} decimal_point={sum(r['decimal_point'] for r in rs)}")

    print("\n4. MISSING per year (% of measure cells: empty / -9999 / text)")
    for a in years:
        c = sum((Counter(r["celulas"]) for r in records if r["year"] == a), Counter())
        t = sum(c.values())
        print(f"  {a}: empty {100*c['empty']/t:5.1f}%  -9999 {100*c['-9999']/t:5.1f}%  text {100*c['text']/t:4.2f}%  numero {100*c['numero']/t:5.1f}%")
    tokens = sum((Counter(r["non_numeric"]) for r in records), Counter())
    print("  most common non numeric tokens:", tokens.most_common(5))

    print("\n5. CHAVE (codigo + date/hour)")
    print(f"  rows duplicated by the normalised key: {sum(r['duplicated'] for r in records)}; misaligned rows: {sum(r['misaligned'] for r in records)}")
    bad = [(r["year"], r["station_code"], r["header_code"]) for r in records if r["station_code"] != r["header_code"]]
    print(f"  header code different from the file name: {len(bad)} {bad[:5]}")

    print("\n6. COVERAGE (rows against the hours expected from the period in the name)")
    for a in years:
        rs = [r for r in records if r["year"] == a]
        missing_count = sum(max(r["esperadas"] - r["rows"], 0) for r in rs)
        extra = sum(max(r["rows"] - r["esperadas"], 0) for r in rs)
        matching = sum(r["rows"] == r["esperadas"] for r in rs)
        print(f"  {a}: equal {matching}/{len(rs)}, missing rows {missing_count}, extra rows {extra}")

    print("\n7. STATION METADATA over the years")
    by_code: dict[str, list[dict]] = defaultdict(list)
    for r in records:
        by_code[r["station_code"]].append(r)
    for field in ("alt", "lat", "lon"):
        has_moved = []
        for station_code, rs in by_code.items():
            vs = [r[field] for r in rs if r[field] is not None]
            if len(set(vs)) > 1:
                has_moved.append((station_code, max(vs) - min(vs)))
        print(f"  {field}: {len(has_moved)} of {len(by_code)} stations with more than one value; largest change {max((d for _, d in has_moved), default=0):.5f}")


def main() -> None:
    records = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for file_path in sorted(pasta.glob("*")):
            records.append(read_file(file_path, int(pasta.name)))
    OUTPUT.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
    summary(records)


if __name__ == "__main__":
    main()
