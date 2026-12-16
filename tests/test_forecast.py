import pandas as pd

from core.forecast import mean_error


def test_as_previsoes_sao_comparadas_nas_mesmas_horas():
    frame = pd.DataFrame({"target": [10.0, 20.0, 30.0], "yesterday": [12.0, 20.0, 0.0], "model": [10.0, 25.0, None]})
    result = mean_error(frame, ["yesterday", "model"]).set_index("previsao")
    assert list(result.hours) == [2, 2]
    assert result.error_mw.to_dict() == {"yesterday": 1.0, "model": 2.5}
    assert result.error_over_generated_pct["model"] == 16.7
