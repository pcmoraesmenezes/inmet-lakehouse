"""Decide quais anos precisam ser carregados de novo."""


def pending_years(manifesto: dict[int, dict], aprovados: dict[int, str], forcar: tuple[int, ...] = ()) -> list[int]:
    """Anos cujo zip do manifesto difere do último que passou por todas as camadas, mais os forçados."""
    return sorted(year for year, registro in manifesto.items()
                  if year in forcar or aprovados.get(year) != registro["sha256"])
