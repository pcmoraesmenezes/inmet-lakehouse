"""Downloads the yearly INMET zips to raw and records each download in the manifest."""
import hashlib
import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RAW = Path("/Volumes/workspace/inmet/raw")
MANIFEST = RAW / "manifest.jsonl"
URL = "https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip"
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


def download(year: int) -> dict:
    now = datetime.now(timezone.utc)
    destination = RAW / "zips" / str(year) / f"{now:%Y%m%dT%H%M%SZ}.zip"
    return {"year": year, **transfer(URL.format(year=year), destination), "source_file": str(destination.relative_to(RAW)),
            "downloaded_at": now.isoformat(timespec="seconds")}


def record_run(manifest: Path, record: dict) -> None:
    rows = manifest.read_text(encoding="utf-8") if manifest.exists() else ""
    tmp = manifest.with_name(manifest.name + ".tmp")
    tmp.write_text(rows + json.dumps(record, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(manifest)


def main(years: list[int]) -> None:
    RAW.mkdir(exist_ok=True)
    for year in years:
        record = download(year)
        record_run(MANIFEST, record)
        print(f"{year}: {record['bytes']} bytes, sha256 {record['sha256'][:16]}, Last-Modified {record['last_modified']}")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:] if a.lstrip("-").isdigit()])
