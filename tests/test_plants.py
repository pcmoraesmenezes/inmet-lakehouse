import pandas as pd
import pytest

from core import geo
from core.plants import registry, spread_km, ceg_number, status_by_month, plant_links


def siga(*rows):
    column_names = ["IdeNucleoCEG", "NomEmpreendimento", "SigUFPrincipal", "NumCoordNEmpreendimento",
               "NumCoordEEmpreendimento", "MdaPotenciaOutorgadaKw"]
    return pd.DataFrame(rows, columns=column_names)


def relationship(*rows):
    column_names = ["id_ons_conjunto", "ceg", "dat_iniciorelacionamento", "dat_fimrelacionamento"]
    return pd.DataFrame(rows, columns=column_names)


REGISTRY = siga(("000008", "E", "MG", "-20,12479858", "-43,87020250", "1400,00"),
                ("000009", "F", "MG", "0,00000000", "0,00000000", "3972,00"),
                ("000010", "G", "MG", "-20,13754468", "-43,89192620", "1440,00"))


def test_ceg_number_ignores_the_version_format():
    assert list(ceg_number(pd.Series(["PCH.PH.MG.000008-6.1", "PCH.PH.MG.000008-6.01"]))) == [8, 8]


def test_zero_coordinate_is_ignored_and_the_valid_one_falls_in_the_state():
    plants = registry(REGISTRY, geo.load_outlines()).set_index("ceg_core")
    assert (plants.has_coordinates[8], plants.inside_state[8]) == (True, True)
    assert plants.has_coordinates[9] == False  # noqa: E712
    assert pd.isna(plants.lat[9])


def months(*rows):
    return pd.DataFrame(rows, columns=["id_ons", "ceg", "is_group", "month", "mwh"])


def link_plants(generation, rel):
    return plant_links(generation, rel).merge(registry(REGISTRY, geo.load_outlines()), on="ceg_core", how="left")


def test_group_only_counts_plants_active_in_the_month():
    generation = months(("CJ1", None, True, "2020-01-01", 1.0), ("CJ1", None, True, "2022-01-01", 1.0))
    rel = relationship(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None),
                  ("CJ1", "PCH.PH.MG.000009-4.01", "2021-01-01", None))
    assert list(status_by_month(generation, link_plants(generation, rel)).link_status) == ["linked", "partly linked"]


@pytest.mark.parametrize("row, expected", [
    (("X", "PCH.PH.MG.000009-4.01", False, "2020-01-01", 1.0), "no coordinates"),
    (("X", "PCH.PH.MG.999999-0.01", False, "2020-01-01", 1.0), "no coordinates"),
    (("PQU_MG", None, False, "2020-01-01", 1.0), "PQU aggregate"),
    (("CJ9", None, True, "2020-01-01", 1.0), "no active plant"),
])
def test_status_of_unlinked_rows(row, expected):
    generation = months(row, ("CJ1", None, True, "2020-01-01", 1.0))
    rel = relationship(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None))
    assert status_by_month(generation, link_plants(generation, rel)).link_status[0] == expected


def test_spread_is_the_longest_distance_to_the_centre():
    generation = months(("CJ1", None, True, "2020-01-01", 1.0))
    rel = relationship(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None),
                  ("CJ1", "PCH.PH.MG.000010-8.01", "2019-01-01", None))
    assert spread_km(link_plants(generation, rel))["CJ1"] == pytest.approx(1.3, abs=0.2)
