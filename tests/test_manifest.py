from core.manifest import latest_by_url


def test_republication_takes_the_newest_record():
    records = [{"url": "b", "sha256": "1"}, {"url": "a", "sha256": "2"}, {"url": "b", "sha256": "3"}]
    assert [r["sha256"] for r in latest_by_url(records)] == ["2", "3"]
