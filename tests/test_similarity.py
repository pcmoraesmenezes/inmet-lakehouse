import numpy as np
import pandas as pd

from analysis.similarity import by_band, without_cycle


def test_ciclo_diario_comum_nao_conta_como_semelhanca():
    hours = pd.date_range("2024-01-01", periods=24 * 60, freq="h")
    cycle = np.sin(hours.hour.to_numpy() / 24 * 2 * np.pi) * 10
    noise = np.random.default_rng(0).normal(size=(len(hours), 2))
    frame = pd.DataFrame(cycle[:, None] + noise, index=hours, columns=["A", "B"])
    assert frame.corr().iloc[0, 1] > 0.9
    assert abs(without_cycle(frame).corr().iloc[0, 1]) < 0.15


def test_pares_entram_na_faixa_da_distancia():
    correlation = pd.DataFrame([[1.0, 0.8, 0.2], [0.8, 1.0, 0.3], [0.2, 0.3, 1.0]], index=list("ABC"), columns=list("ABC"))
    locations = pd.DataFrame({"lat": [-20.0, -20.1, -21.5], "lon": [-44.0, -44.0, -44.0]}, index=list("ABC"))
    bands = {f["up_to_km"]: (f["pairs"], f["median_value"]) for f in by_band(correlation, locations)}
    assert bands == {25: (1, 0.8), 200: (2, 0.25)}
