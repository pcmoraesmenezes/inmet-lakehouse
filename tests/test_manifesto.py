from etl.manifesto import ultimos_por_url


def test_republicacao_vale_o_registro_mais_novo():
    registros = [{"url": "b", "sha256": "1"}, {"url": "a", "sha256": "2"}, {"url": "b", "sha256": "3"}]
    assert [r["sha256"] for r in ultimos_por_url(registros)] == ["2", "3"]
