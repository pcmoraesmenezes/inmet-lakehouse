from ingest.download_ons import YEARS, nomes


def test_um_arquivo_por_ano_ate_2021_e_um_por_mes_depois():
    assert nomes(2021) == ["GERACAO_USINA-2_2021.parquet"]
    assert nomes(2022)[0] == "GERACAO_USINA-2_2022_01.parquet"
    assert sum(len(nomes(year)) for year in YEARS) == 42
