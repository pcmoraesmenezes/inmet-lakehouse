"""Distância entre onde a energia é gerada e a estação mais próxima que tinha dado no mesmo ano."""
import numpy as np
import pandas as pd

from core.geo import EARTH_RADIUS_KM


def distances_km(lat: float, lon: float, lats: np.ndarray, lons: np.ndarray) -> np.ndarray:
    p1, p2 = np.radians(lat), np.radians(lats)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lons - lon) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(a))


def points_by_year(geracao: pd.DataFrame, ligados: pd.DataFrame) -> pd.DataFrame:
    """Acrescenta a cada unidade e ano a coordenada mediana das usinas vigentes naquele ano."""
    com_local = ligados.loc[ligados.has_coordinates.eq(True), ["unidade", "inicio", "fim", "lat", "lon"]]
    pares = geracao[["unidade", "year"]].drop_duplicates().merge(com_local, on="unidade")
    inicio_ano = pd.to_datetime(pares.year.astype(str) + "-01-01")
    fim_ano = pd.to_datetime(pares.year.astype(str) + "-12-31")
    vigente = (pares.inicio.isna() | (pares.inicio <= fim_ano)) & (pares.fim.isna() | (pares.fim >= inicio_ano))
    # Mediana: uma coordenada errada no cadastro arrastaria a media por centenas de quilometros.
    pontos = pares[vigente].groupby(["unidade", "year"])[["lat", "lon"]].median().reset_index()
    return geracao.merge(pontos, on=["unidade", "year"], how="left")


def nearest(pontos: pd.DataFrame, estacoes: pd.DataFrame) -> pd.DataFrame:
    """Para cada ponto, a estação do mesmo ano mais próxima e a distância; vazio quando não há."""
    por_ano = {year: (g.station_code.to_numpy(), g.lat.to_numpy(float), g.lon.to_numpy(float)) for year, g in estacoes.groupby("year")}
    achados = []
    for p in pontos.itertuples():
        if pd.isna(p.lat) or p.year not in por_ano:
            achados.append((None, float("nan")))
            continue
        cods, lats, lons = por_ano[p.year]
        km = distances_km(p.lat, p.lon, lats, lons)
        i = int(np.argmin(km))
        achados.append((cods[i], float(km[i])))
    return pontos.assign(estacao=[c for c, _ in achados], km=[k for _, k in achados])


def juncao(medidas: pd.DataFrame, limite_km: float) -> pd.DataFrame:
    """Uma linha por unidade e ano, com a estação e a distância só quando ela está dentro do limite."""
    fora = ~(medidas.km <= limite_km)
    tabela = medidas[["tipo", "unidade", "year", "estacao", "km"]].copy()
    tabela.loc[fora, "estacao"] = None
    tabela.loc[fora, "km"] = float("nan")
    return tabela


def cobertura(medidas: pd.DataFrame, limites: list[int]) -> pd.DataFrame:
    """Percentual da energia de cada tipo com estação até cada limite."""
    total = medidas.groupby("tipo").mwh.sum()
    return pd.DataFrame({f"{limite} km": 100 * medidas[medidas.km <= limite].groupby("tipo").mwh.sum().reindex(total.index, fill_value=0) / total
                         for limite in limites}).round(1)
