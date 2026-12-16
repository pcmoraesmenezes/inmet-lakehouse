import numpy as np
import pandas as pd

from analysis.similarity import por_faixa, sem_ciclo


def test_ciclo_diario_comum_nao_conta_como_semelhanca():
    horas = pd.date_range("2024-01-01", periods=24 * 60, freq="h")
    ciclo = np.sin(horas.hour.to_numpy() / 24 * 2 * np.pi) * 10
    ruido = np.random.default_rng(0).normal(size=(len(horas), 2))
    quadro = pd.DataFrame(ciclo[:, None] + ruido, index=horas, columns=["A", "B"])
    assert quadro.corr().iloc[0, 1] > 0.9
    assert abs(sem_ciclo(quadro).corr().iloc[0, 1]) < 0.15


def test_pares_entram_na_faixa_da_distancia():
    correlacao = pd.DataFrame([[1.0, 0.8, 0.2], [0.8, 1.0, 0.3], [0.2, 0.3, 1.0]], index=list("ABC"), columns=list("ABC"))
    locais = pd.DataFrame({"lat": [-20.0, -20.1, -21.5], "lon": [-44.0, -44.0, -44.0]}, index=list("ABC"))
    faixas = {f["ate_km"]: (f["pares"], f["mediana"]) for f in por_faixa(correlacao, locais)}
    assert faixas == {25: (1, 0.8), 200: (2, 0.25)}
