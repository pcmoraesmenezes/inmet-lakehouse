"""Leitura do manifesto de downloads."""


def ultimos_por_url(registros: list[dict]) -> list[dict]:
    """O download mais novo de cada origem, na ordem das URLs."""
    ultimos = {registro["url"]: registro for registro in registros}
    return [ultimos[url] for url in sorted(ultimos)]
