"""Download that only repeats what changed at the source, with a manifest."""
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from ingest.download_inmet import record_run, transfer


def remote_version(url: str) -> tuple[int, str]:
    request_spec = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request_spec, timeout=60) as resp:
        return int(resp.headers["Content-Length"]), resp.headers.get("Last-Modified")


def downloaded(manifest: Path) -> dict[str, tuple[int, str]]:
    if not manifest.exists():
        return {}
    records = (json.loads(row) for row in manifest.read_text(encoding="utf-8").splitlines())
    return {r["url"]: (r["bytes"], r["last_modified"]) for r in records}


def download_if_changed(url: str, raw: Path, manifest: Path, already: dict, extras: dict) -> int:
    name = Path(url.rsplit("/", 1)[1])
    if already.get(url) == remote_version(url):
        print(f"{name}: unchanged")
        return 0
    now = datetime.now(timezone.utc)
    destination = raw / name.stem / f"{now:%Y%m%dT%H%M%SZ}{name.suffix}"
    record = {**extras, **transfer(url, destination), "source_file": str(destination.relative_to(raw)),
                "downloaded_at": now.isoformat(timespec="seconds")}
    record_run(manifest, record)
    print(f"{name}: {record['bytes'] / 1e6:.1f} MB, sha256 {record['sha256'][:16]}")
    return record["bytes"]
