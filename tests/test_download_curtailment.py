from ingest.download_curtailment import arquivos


def test_um_arquivo_por_mes_do_primeiro_publicado_ate_o_fim_da_geracao():
    nomes = {fonte: [url.rsplit("/", 1)[1] for f, _, url in arquivos() if f == fonte] for fonte in ("eolica", "solar")}
    assert (len(nomes["eolica"]), len(nomes["solar"])) == (39, 9)
    assert nomes["eolica"][0] == "RESTRICAO_COFF_EOLICA_2021_10.parquet"
    assert nomes["solar"][0] == "RESTRICAO_COFF_FOTOVOLTAICA_2024_04.parquet"
    assert nomes["eolica"][-1] == "RESTRICAO_COFF_EOLICA_2024_12.parquet"
