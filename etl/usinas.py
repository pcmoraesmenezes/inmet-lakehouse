"""Liga a geração do ONS às usinas do SIGA: direto pelo CEG ou pelos membros de um conjunto, na data."""
import pandas as pd

from analise import geo

# ONS e ANEEL escrevem a versao do CEG de formas diferentes; o numero do meio e o que identifica a usina.
NUCLEO = r"\.(\d{6})-"


def nucleo(ceg: pd.Series) -> pd.Series:
    return pd.to_numeric(ceg.str.extract(NUCLEO, expand=False), errors="coerce").astype("Int64")


def decimal(texto: pd.Series) -> pd.Series:
    return pd.to_numeric(texto.str.replace(",", ".", regex=False), errors="coerce")


def cadastro(siga: pd.DataFrame, contornos: dict) -> pd.DataFrame:
    """Uma linha por número de CEG, com a coordenada conferida contra o contorno do estado declarado."""
    usinas = pd.DataFrame({
        "nucleo_ceg": pd.to_numeric(siga.IdeNucleoCEG, errors="coerce").astype("Int64"),
        "nome_siga": siga.NomEmpreendimento, "uf_siga": siga.SigUFPrincipal,
        "lat": decimal(siga.NumCoordNEmpreendimento), "lon": decimal(siga.NumCoordEEmpreendimento),
        "potencia_kw": decimal(siga.MdaPotenciaOutorgadaKw),
    })
    # Zero e o preenchimento de quem nao tem coordenada, nao um ponto no mapa.
    zerada = (usinas.lat == 0) | (usinas.lon == 0)
    usinas.loc[zerada, ["lat", "lon"]] = float("nan")
    usinas["tem_coordenada"] = usinas.lat.notna() & usinas.lon.notna()
    usinas["dentro_da_uf"] = [bool(tem and uf in contornos and geo.na_uf(lo, la, contornos[uf]))
                              for tem, uf, la, lo in zip(usinas.tem_coordenada, usinas.uf_siga, usinas.lat, usinas.lon)]
    return (usinas.sort_values("tem_coordenada", ascending=False, kind="stable")
            .drop_duplicates("nucleo_ceg").dropna(subset=["nucleo_ceg"]))


def vinculos(geracao: pd.DataFrame, relacao: pd.DataFrame) -> pd.DataFrame:
    """Para cada unidade de geração, as usinas que a compõem e quando.

    Unidade é o CEG, quando a geração o traz, ou o identificador do conjunto.
    """
    diretas = geracao.loc[geracao.ceg.notna(), ["ceg"]].drop_duplicates()
    diretas = diretas.assign(unidade=diretas.ceg, inicio=pd.NaT, fim=pd.NaT, origem="direta")
    conjuntos = geracao.loc[geracao.ceg.isna() & geracao.conjunto, "id_ons"].str.strip().str.upper().unique()
    membros = relacao[relacao.id_ons_conjunto.str.strip().str.upper().isin(conjuntos)]
    membros = pd.DataFrame({
        "ceg": membros.ceg, "unidade": membros.id_ons_conjunto.str.strip().str.upper(),
        "inicio": pd.to_datetime(membros.dat_iniciorelacionamento, errors="coerce"),
        "fim": pd.to_datetime(membros.dat_fimrelacionamento, errors="coerce"), "origem": "conjunto",
    })
    todos = pd.concat([diretas, membros], ignore_index=True)
    todos["nucleo_ceg"] = nucleo(todos.ceg)
    return todos


def situacao_por_mes(geracao: pd.DataFrame, ligados: pd.DataFrame) -> pd.DataFrame:
    """Marca cada mês de geração com o quanto das usinas daquele mês tem local conhecido."""
    meses = geracao.copy()
    meses["unidade"] = meses.ceg.where(meses.ceg.notna(), meses.id_ons.str.strip().str.upper())
    meses["linha"] = range(len(meses))
    pares = meses[["linha", "unidade", "mes"]].merge(ligados[["unidade", "inicio", "fim", "tem_coordenada"]], on="unidade")
    mes = pd.to_datetime(pares.mes)
    vigente = ((pares.inicio.isna() | (pares.inicio <= mes + pd.offsets.MonthEnd(0)))
               & (pares.fim.isna() | (pares.fim >= mes)))
    contagem = (pares[vigente].assign(local=lambda p: p.tem_coordenada.fillna(False).astype(bool))
                .groupby("linha").local.agg(["size", "sum"]))
    meses = meses.join(contagem, on="linha")
    meses["situacao"] = "sem usina vigente"
    meses.loc[meses["size"] > 0, "situacao"] = "sem coordenada"
    meses.loc[meses["sum"] > 0, "situacao"] = "ligada em parte"
    meses.loc[(meses["size"] > 0) & (meses["sum"] == meses["size"]), "situacao"] = "ligada"
    meses.loc[meses.ceg.isna() & ~meses.conjunto, "situacao"] = "agregado PQU"
    return meses.drop(columns=["linha", "size", "sum"])


def espalhamento_km(ligados: pd.DataFrame) -> pd.Series:
    """Maior distância de uma usina ao centro do seu conjunto."""
    com_local = ligados[(ligados.origem == "conjunto") & ligados.tem_coordenada.fillna(False).astype(bool)]
    centro = com_local.groupby("unidade")[["lat", "lon"]].transform("mean")
    distancias = [geo.distancia_km(la, lo, cla, clo) for la, lo, cla, clo in zip(com_local.lat, com_local.lon, centro.lat, centro.lon)]
    return pd.Series(distancias, index=com_local.unidade).groupby(level=0).max()
