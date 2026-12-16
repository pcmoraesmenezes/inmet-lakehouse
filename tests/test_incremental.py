from core.incremental import anos_pendentes

MANIFESTO = {2023: {"sha256": "a"}, 2024: {"sha256": "b"}}


def test_ano_com_o_mesmo_zip_nao_volta():
    assert anos_pendentes(MANIFESTO, {2023: "a", 2024: "b"}) == []


def test_zip_republicado_ou_nunca_aprovado_volta():
    assert anos_pendentes(MANIFESTO, {2023: "outro"}) == [2023, 2024]


def test_ano_forcado_volta_mesmo_sem_mudar():
    assert anos_pendentes(MANIFESTO, {2023: "a", 2024: "b"}, forcar=(2024,)) == [2024]
