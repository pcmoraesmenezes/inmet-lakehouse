"""Decides which years need to be loaded again."""


def pending_years(manifesto: dict[int, dict], aprovados: dict[int, str], forcar: tuple[int, ...] = ()) -> list[int]:
    """Years whose zip in the manifest differs from the last one that passed every layer, plus the forced ones."""
    return sorted(year for year, registro in manifesto.items()
                  if year in forcar or aprovados.get(year) != registro["sha256"])
