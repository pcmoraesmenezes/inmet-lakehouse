from ingest.download_ons import YEARS, names


def test_one_file_per_year_until_2021_and_per_month_after():
    assert names(2021) == ["GERACAO_USINA-2_2021.parquet"]
    assert names(2022)[0] == "GERACAO_USINA-2_2022_01.parquet"
    assert sum(len(names(year)) for year in YEARS) == 42
