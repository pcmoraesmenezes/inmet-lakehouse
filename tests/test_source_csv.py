from core.source_csv import delta_column_name, formato


def test_formato_pela_codificacao_e_pelo_cabecalho():
    assert formato("Nome;Município\n1;São".encode("latin-1")) == ("ISO-8859-1", ";")
    assert formato("a,b\n1,ç".encode("utf-8")) == ("UTF-8", ",")


def test_nome_de_coluna_sem_caractere_recusado():
    assert delta_column_name("\ufeffPotência (kW)") == "Potência_kW_"
