"""Error of each generation forecast, always over the same hours for all of them."""
import pandas as pd


def mean_error(quadro: pd.DataFrame, previsoes: list[str]) -> pd.DataFrame:
    """Mean absolute error in MW and the share that the summed error is of the summed generation."""
    comuns = quadro.dropna(subset=["alvo", *previsoes])
    erros = {name: (comuns[name] - comuns.alvo).abs() for name in previsoes}
    return pd.DataFrame([{"previsao": name, "erro_mw": round(erro.mean(), 2),
                          "erro_sobre_o_gerado_pct": round(100 * erro.sum() / comuns.alvo.sum(), 1),
                          "horas": len(comuns)} for name, erro in erros.items()])
