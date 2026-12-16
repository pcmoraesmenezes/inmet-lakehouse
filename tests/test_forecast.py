import pandas as pd

from core.forecast import erro_medio


def test_as_previsoes_sao_comparadas_nas_mesmas_horas():
    quadro = pd.DataFrame({"alvo": [10.0, 20.0, 30.0], "ontem": [12.0, 20.0, 0.0], "modelo": [10.0, 25.0, None]})
    resultado = erro_medio(quadro, ["ontem", "modelo"]).set_index("previsao")
    assert list(resultado.horas) == [2, 2]
    assert resultado.erro_mw.to_dict() == {"ontem": 1.0, "modelo": 2.5}
    assert resultado.erro_sobre_o_gerado_pct["modelo"] == 16.7
