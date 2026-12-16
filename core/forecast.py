"""Erro de cada previsão de geração, sempre nas mesmas horas para todas."""
import pandas as pd


def mean_error(quadro: pd.DataFrame, previsoes: list[str]) -> pd.DataFrame:
    """Erro absoluto médio em MW e quanto o erro somado representa da geração somada."""
    comuns = quadro.dropna(subset=["alvo", *previsoes])
    erros = {name: (comuns[name] - comuns.alvo).abs() for name in previsoes}
    return pd.DataFrame([{"previsao": name, "erro_mw": round(erro.mean(), 2),
                          "erro_sobre_o_gerado_pct": round(100 * erro.sum() / comuns.alvo.sum(), 1),
                          "horas": len(comuns)} for name, erro in erros.items()])
