"""Renames the keys of the download manifests already stored to English. Safe to run more than once."""
import json
from pathlib import Path

RAW = Path("/Volumes/workspace/inmet/raw")
NEW_KEYS = {"ano": "year", "arquivo": "source_file", "baixado_em": "downloaded_at", "fonte": "source_type"}


def rename_keys(root: Path) -> int:
    changed = 0
    for manifest in sorted(root.rglob("manifest*.jsonl")):
        records = [json.loads(line) for line in manifest.read_text(encoding="utf-8").splitlines()]
        if not any(NEW_KEYS.keys() & record.keys() for record in records):
            continue
        renamed = [{NEW_KEYS.get(key, key): value for key, value in record.items()} for record in records]
        # The volume rejects appends, so the file is rewritten through a temporary one.
        temporary = manifest.with_name(manifest.name + ".tmp")
        temporary.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in renamed), encoding="utf-8")
        temporary.replace(manifest)
        changed += 1
    return changed


if __name__ == "__main__":
    print(f"{rename_keys(RAW)} manifest(s) rewritten")
