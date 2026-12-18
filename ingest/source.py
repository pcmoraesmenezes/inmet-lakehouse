"""Download that only repeats what changed at the source, with a manifest."""
import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

CHUNK = 1 << 20


def transfer(url: str, destination: Path) -> dict:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request_spec = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    sha = hashlib.sha256()
    with urllib.request.urlopen(request_spec, timeout=120) as resp, destination.open("wb") as sink:
        expected = int(resp.headers["Content-Length"])
        last_modified_header = resp.headers.get("Last-Modified")
        while chunk := resp.read(CHUNK):
            sha.update(chunk)
            sink.write(chunk)
    size_of = destination.stat().st_size
    if size_of != expected:
        destination.unlink()
        raise RuntimeError(f"{url}: received {size_of} of {expected} bytes")
    return {"url": url, "bytes": size_of, "sha256": sha.hexdigest(), "last_modified": last_modified_header}


def record_run(manifest: Path, record: dict) -> None:
    rows = manifest.read_text(encoding="utf-8") if manifest.exists() else ""
    tmp = manifest.with_name(manifest.name + ".tmp")
    tmp.write_text(rows + json.dumps(record, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(manifest)


def remote_version(url: str) -> tuple[int, str]:
    request_spec = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request_spec, timeout=60) as resp:
        return int(resp.headers["Content-Length"]), resp.headers.get("Last-Modified")


def downloaded(manifest: Path) -> dict[str, tuple[int, str]]:
    if not manifest.exists():
        return {}
    records = (json.loads(row) for row in manifest.read_text(encoding="utf-8").splitlines())
    return {r["url"]: (r["bytes"], r["last_modified"]) for r in records}


def download_if_changed(url: str, raw: Path, manifest: Path, already: dict, extras: dict, folder: str = "") -> int:
    name = Path(url.rsplit("/", 1)[1])
    if already.get(url) == remote_version(url):
        print(f"{name}: unchanged")
        return 0
    now = datetime.now(timezone.utc)
    destination = raw / folder / name.stem / f"{now:%Y%m%dT%H%M%SZ}{name.suffix}"
    record = {**extras, **transfer(url, destination), "source_file": str(destination.relative_to(raw)),
              "downloaded_at": now.isoformat(timespec="seconds")}
    record_run(manifest, record)
    print(f"{name}: {record['bytes'] / 1e6:.1f} MB, sha256 {record['sha256'][:16]}")
    return record["bytes"]
