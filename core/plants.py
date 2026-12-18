"""Links ONS generation to SIGA plants: directly by CEG or through the members of a group, at the date."""
import pandas as pd

from core import geo

# ONS and ANEEL write the CEG version differently; the middle number is what identifies the plant.
CEG_NUMBER_PATTERN = r"\.(\d{6})-"


def ceg_number(ceg: pd.Series) -> pd.Series:
    return pd.to_numeric(ceg.str.extract(CEG_NUMBER_PATTERN, expand=False), errors="coerce").astype("Int64")


def decimal(text: pd.Series) -> pd.Series:
    return pd.to_numeric(text.str.replace(",", ".", regex=False), errors="coerce")


def registry(siga: pd.DataFrame, outlines: dict) -> pd.DataFrame:
    """One row per CEG number, with the coordinate checked against the outline of the declared state."""
    plants = pd.DataFrame({
        "ceg_core": pd.to_numeric(siga.IdeNucleoCEG, errors="coerce").astype("Int64"),
        "siga_name": siga.NomEmpreendimento, "siga_state": siga.SigUFPrincipal,
        "lat": decimal(siga.NumCoordNEmpreendimento), "lon": decimal(siga.NumCoordEEmpreendimento),
        "capacity_kw": decimal(siga.MdaPotenciaOutorgadaKw),
    })
    # Zero is what fills a missing coordinate, not a point on the map.
    zeroed = (plants.lat == 0) | (plants.lon == 0)
    plants.loc[zeroed, ["lat", "lon"]] = float("nan")
    plants["has_coordinates"] = plants.lat.notna() & plants.lon.notna()
    plants["inside_state"] = [bool(has and state in outlines and geo.is_in_state(lo, la, outlines[state]))
                              for has, state, la, lo in zip(plants.has_coordinates, plants.siga_state, plants.lat, plants.lon)]
    return (plants.sort_values("has_coordinates", ascending=False, kind="stable")
            .drop_duplicates("ceg_core").dropna(subset=["ceg_core"]))


def plant_links(generation: pd.DataFrame, relationship: pd.DataFrame) -> pd.DataFrame:
    """For each generation unit, the plants that make it up and when.

    A unit is the CEG, when generation brings it, or the group identifier.
    """
    direct = generation.loc[generation.ceg.notna(), ["ceg"]].drop_duplicates()
    direct = direct.assign(unit=direct.ceg, start=pd.NaT, end=pd.NaT, origin="direct")
    plant_groups = generation.loc[generation.ceg.isna() & generation.is_group, "id_ons"].str.strip().str.upper().unique()
    members = relationship[relationship.id_ons_conjunto.str.strip().str.upper().isin(plant_groups)]
    members = pd.DataFrame({
        "ceg": members.ceg, "unit": members.id_ons_conjunto.str.strip().str.upper(),
        "start": pd.to_datetime(members.dat_iniciorelacionamento, errors="coerce"),
        "end": pd.to_datetime(members.dat_fimrelacionamento, errors="coerce"), "origin": "group",
    })
    everything = pd.concat([direct, members], ignore_index=True)
    everything["ceg_core"] = ceg_number(everything.ceg)
    return everything


def status_by_month(generation: pd.DataFrame, linked: pd.DataFrame) -> pd.DataFrame:
    """Marks each generation month with how much of that month's plants has a known location."""
    months = generation.copy()
    months["unit"] = months.ceg.where(months.ceg.notna(), months.id_ons.str.strip().str.upper())
    months["row"] = range(len(months))
    pairs = months[["row", "unit", "month"]].merge(linked[["unit", "start", "end", "has_coordinates"]], on="unit")
    month = pd.to_datetime(pairs.month)
    active = ((pairs.start.isna() | (pairs.start <= month + pd.offsets.MonthEnd(0)))
               & (pairs.end.isna() | (pairs.end >= month)))
    counts = (pairs[active].assign(location=lambda p: p.has_coordinates.eq(True))
                .groupby("row").location.agg(["size", "sum"]))
    months = months.join(counts, on="row")
    months["link_status"] = "no active plant"
    months.loc[months["size"] > 0, "link_status"] = "no coordinates"
    months.loc[months["sum"] > 0, "link_status"] = "partly linked"
    months.loc[(months["size"] > 0) & (months["sum"] == months["size"]), "link_status"] = "linked"
    months.loc[months.ceg.isna() & ~months.is_group, "link_status"] = "PQU aggregate"
    return months.drop(columns=["row", "size", "sum"])


def spread_km(linked: pd.DataFrame) -> pd.Series:
    """Longest distance from a plant to the centre of its group."""
    with_location = linked[(linked.origin == "group") & linked.has_coordinates.eq(True)]
    centre = with_location.groupby("unit")[["lat", "lon"]].transform("mean")
    distances = [geo.distance_km(la, lo, cla, clo) for la, lo, cla, clo in zip(with_location.lat, with_location.lon, centre.lat, centre.lon)]
    return pd.Series(distances, index=with_location.unit).groupby(level=0).max()
