"""Decide quais anos precisam ser carregados de novo."""


def anos_pendentes(manifesto: dict[int, dict], aprovados: dict[int, str], forcar: tuple[int, ...] = ()) -> list[int]:
    """Anos cujo zip do manifesto difere do último que passou por todas as camadas, mais os forçados."""
    return sorted(ano for ano, registro in manifesto.items()
                  if ano in forcar or aprovados.get(ano) != registro["sha256"])
