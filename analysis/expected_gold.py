"""Expected gold computed from the local CSV files: dimension and fact rows per year, to compare with Databricks."""
import numpy as np
import pandas as pd

from core import geo
from core import dimension
from core.source_files import CODE_AND_NAME_IN_FILE, MG_CSV_DIR, read_raw
from core.transform import MEASURE_COLUMNS, decimal

LIMITE_RADIACAO_KJM2 = 5000


def estacoes_em_mg() -> pd.DataFrame:
    aneis = geo.load_outline()
    linhas = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for arq in sorted(pasta.glob("*.CSV")):
            region, state, _, _, lat, lon, alt, _ = read_raw(arq)[0]
            name = CODE_AND_NAME_IN_FILE.fullmatch(arq.name)
            lat, lon = decimal(lat), decimal(lon)
            em_mg = lat is not None and lon is not None and geo.dentro(lon, lat, aneis)
            linhas.append(dict(station_code=name["station_code"], year=int(pasta.name), name=name["name"], state=state, region=region, lat=lat,
                               lon=lon, alt=decimal(alt), founded_on=None, em_mg=em_mg, arquivo=arq))
    return pd.DataFrame(linhas)


def linhas_da_prata(arquivo) -> int:
    df = pd.read_csv(arquivo, sep=";", skiprows=9, header=None, dtype=str, encoding="latin-1",
                     keep_default_na=False, usecols=range(2, 19))
    df.columns = MEASURE_COLUMNS
    numeros = df.mask(df.isin(["", "-9999"])).apply(lambda s: pd.to_numeric(s.str.replace(",", "."), errors="coerce"))
    numeros.loc[numeros["radiation_kj_m2"] > LIMITE_RADIACAO_KJM2, "radiation_kj_m2"] = np.nan
    return int(numeros.notna().any(axis=1).sum())


def main() -> None:
    est = estacoes_em_mg()
    dim = dimension.build_versions(est[est.em_mg])
    versoes = dim.groupby("station_code").size()
    print(f"dim_station: {len(dim)} rows, {dim.station_code.nunique()} stations, {int((versoes > 1).sum())} with more than one version "
          f"(limites {dimension.POSITION_LIMIT_M} m e {dimension.ALTITUDE_LIMIT_M} m)")
    por_ano = est[est.em_mg].groupby("year").arquivo.apply(lambda arqs: sum(linhas_da_prata(a) for a in arqs))
    print("expected fact per year:", {int(a): int(n) for a, n in por_ano.items()}, "| total:", int(por_ano.sum()))


if __name__ == "__main__":
    main()
