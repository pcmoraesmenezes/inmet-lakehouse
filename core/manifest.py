"""Reading of the download manifest."""


def latest_by_url(registros: list[dict]) -> list[dict]:
    """The newest download of each source, in URL order."""
    ultimos = {registro["url"]: registro for registro in registros}
    return [ultimos[url] for url in sorted(ultimos)]
