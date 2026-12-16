"""Reading of the download manifest."""


def latest_by_url(records: list[dict]) -> list[dict]:
    """The newest download of each source, in URL order."""
    latest_records = {record["url"]: record for record in records}
    return [latest_records[url] for url in sorted(latest_records)]
