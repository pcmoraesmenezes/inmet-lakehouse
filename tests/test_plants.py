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


def test_nucleo_ignora_o_formato_da_versao():
    assert list(ceg_number(pd.Series(["PCH.PH.MG.000008-6.1", "PCH.PH.MG.000008-6.01"]))) == [8, 8]


def test_coordenada_zerada_nao_vale_e_a_valida_cai_no_estado():
    plants = registry(REGISTRY, geo.load_outlines()).set_index("ceg_core")
    assert (plants.has_coordinates[8], plants.inside_state[8]) == (True, True)
    assert plants.has_coordinates[9] == False  # noqa: E712
    assert pd.isna(plants.lat[9])


def months(*rows):
    return pd.DataFrame(rows, columns=["id_ons", "ceg", "is_group", "month", "mwh"])


def link_plants(generation, rel):
    return plant_links(generation, rel).merge(registry(REGISTRY, geo.load_outlines()), on="ceg_core", how="left")


def test_conjunto_so_conta_quem_estava_vigente_no_mes():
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
def test_situacao_de_quem_nao_liga(row, expected):
    generation = months(row, ("CJ1", None, True, "2020-01-01", 1.0))
    rel = relationship(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None))
    assert status_by_month(generation, link_plants(generation, rel)).link_status[0] == expected


def test_espalhamento_e_a_maior_distancia_ao_centro():
    generation = months(("CJ1", None, True, "2020-01-01", 1.0))
    rel = relationship(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None),
                  ("CJ1", "PCH.PH.MG.000010-8.01", "2019-01-01", None))
    assert spread_km(link_plants(generation, rel))["CJ1"] == pytest.approx(1.3, abs=0.2)
