"""Compares the digests two engines returned for the same suite (CSV with q, n, digest)."""
import csv
import math
import sys
from pathlib import Path

ABS_TOLERANCE = 0.01
REL_TOLERANCE = 1e-12


def read_digests(path: Path) -> dict[str, tuple[int, list[str]]]:
    with path.open(newline="", encoding="utf-8") as handle:
        rows = [{key.lower(): value for key, value in row.items()} for row in csv.DictReader(handle)]
    return {row["q"]: (int(row["n"]), row["digest"].split("|")) for row in rows}


def same_field(a: str, b: str) -> bool:
    if a == b:
        return True
    try:
        return math.isclose(float(a), float(b), rel_tol=REL_TOLERANCE, abs_tol=ABS_TOLERANCE)
    except ValueError:
        return False


def compare(left: dict, right: dict) -> list[str]:
    problems = []
    for q in sorted(set(left) | set(right)):
        if q not in left or q not in right:
            problems.append(f"{q}: missing on one side")
            continue
        (n_left, fields_left), (n_right, fields_right) = left[q], right[q]
        if n_left != n_right:
            problems.append(f"{q}: rows {n_left} against {n_right}")
        if len(fields_left) != len(fields_right) or not all(map(same_field, fields_left, fields_right)):
            problems.append(f"{q}: digest {fields_left} against {fields_right}")
    return problems


if __name__ == "__main__":
    found = compare(read_digests(Path(sys.argv[1])), read_digests(Path(sys.argv[2])))
    print("\n".join(found) if found else "8 of 8 queries match")
    sys.exit(1 if found else 0)
