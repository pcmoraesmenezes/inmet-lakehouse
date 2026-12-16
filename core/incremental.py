"""Decides which years need to be loaded again."""


def pending_years(manifest: dict[int, dict], approved_years: dict[int, str], forced: tuple[int, ...] = ()) -> list[int]:
    """Years whose zip in the manifest differs from the last one that passed every layer, plus the forced ones."""
    return sorted(year for year, record in manifest.items()
                  if year in forced or approved_years.get(year) != record["sha256"])
