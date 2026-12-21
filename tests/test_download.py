import urllib.error

from ingest import download_inmet, source


def fake_transfer(url, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(b"zip")
    return {"url": url, "bytes": 3, "sha256": "a", "last_modified": "L1"}


def test_unchanged_file_is_not_downloaded_again(tmp_path, monkeypatch):
    monkeypatch.setattr(source, "remote_version", lambda url: (3, "L1"))
    monkeypatch.setattr(source, "transfer", fake_transfer)
    manifest = tmp_path / "manifest.jsonl"
    args = ("https://x/2024.zip", tmp_path, manifest)
    assert source.download_if_changed(*args, {}, {"year": 2024}, folder="zips") == 3
    assert source.download_if_changed(*args, source.downloaded(manifest), {"year": 2024}, folder="zips") == 0
    assert len(manifest.read_text().splitlines()) == 1


def test_inmet_zip_keeps_its_folder_and_year_in_the_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(source, "remote_version", lambda url: (3, "L1"))
    monkeypatch.setattr(source, "transfer", fake_transfer)
    monkeypatch.setattr(download_inmet, "RAW", tmp_path)
    monkeypatch.setattr(download_inmet, "MANIFEST", tmp_path / "manifest.jsonl")
    download_inmet.main([2024])
    record = source.json.loads((tmp_path / "manifest.jsonl").read_text())
    assert record["year"] == 2024 and record["source_file"].startswith("zips/2024/")


def test_year_not_published_yet_is_skipped(tmp_path, monkeypatch):
    def missing(url):
        raise urllib.error.HTTPError(url, 404, "Not Found", None, None)

    monkeypatch.setattr(source, "remote_version", missing)
    monkeypatch.setattr(download_inmet, "RAW", tmp_path)
    monkeypatch.setattr(download_inmet, "MANIFEST", tmp_path / "manifest.jsonl")
    assert download_inmet.main([2099]) == 0


def test_a_new_raw_folder_is_created_with_its_parents(tmp_path, monkeypatch):
    monkeypatch.setattr(download_inmet, "RAW", tmp_path / "data" / "raw")
    monkeypatch.setattr(download_inmet, "MANIFEST", tmp_path / "data" / "raw" / "manifest.jsonl")
    monkeypatch.setattr(download_inmet, "download_if_changed", lambda *a, **k: 0)
    download_inmet.main([2024])
    assert (tmp_path / "data" / "raw").is_dir()
