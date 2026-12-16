from ingest.download_curtailment import source_files


def test_one_file_per_month_from_first_published_to_end_of_generation():
    names = {source_type: [url.rsplit("/", 1)[1] for f, _, url in source_files() if f == source_type] for source_type in ("wind", "solar")}
    assert (len(names["wind"]), len(names["solar"])) == (39, 9)
    assert names["wind"][0] == "RESTRICAO_COFF_EOLICA_2021_10.parquet"
    assert names["solar"][0] == "RESTRICAO_COFF_FOTOVOLTAICA_2024_04.parquet"
    assert names["wind"][-1] == "RESTRICAO_COFF_EOLICA_2024_12.parquet"
