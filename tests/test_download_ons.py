from ingest.download_ons import YEARS, names


def test_um_arquivo_por_ano_ate_2021_e_um_por_mes_depois():
    assert names(2021) == ["GERACAO_USINA-2_2021.parquet"]
    assert names(2022)[0] == "GERACAO_USINA-2_2022_01.parquet"
    assert sum(len(names(year)) for year in YEARS) == 42
