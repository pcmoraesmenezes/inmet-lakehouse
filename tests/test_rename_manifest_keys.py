import json

from pipelines.jobs.rename_manifest_keys import rename_keys


def test_renames_the_old_keys_once_and_keeps_the_rest(tmp_path):
    manifest = tmp_path / "ons" / "manifest.jsonl"
    manifest.parent.mkdir()
    manifest.write_text('{"ano": 2024, "url": "u"}\n{"arquivo": "b.zip", "url": "v"}\n', encoding="utf-8")
    assert (rename_keys(tmp_path), rename_keys(tmp_path)) == (1, 0)
    assert [json.loads(line) for line in manifest.read_text(encoding="utf-8").splitlines()] == [
        {"year": 2024, "url": "u"}, {"source_file": "b.zip", "url": "v"}]
