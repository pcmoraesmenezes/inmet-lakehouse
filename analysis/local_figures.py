"""The same bronze analysis computed with pandas on the local CSV files, to test the figures and build expected values."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from analysis import figures
from core.source_files import MG_CSV_DIR, read_raw
from core.transform import decimal

SAIDA = MG_CSV_DIR.parent / "figuras_local"
MEASURE_COLUMNS = figures.MEDIDAS


def estacoes() -> pd.DataFrame:
    linhas = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for arq in sorted(pasta.glob("*.CSV")):
            _, _, _, _, lat, lon, alt, _ = read_raw(arq)[0]
            nome_do_arquivo = figures.CODE_AND_NAME_IN_FILE.fullmatch(arq.name)
            linhas.append(dict(arquivo=arq.name, year=int(pasta.name), station_code=nome_do_arquivo["station_code"], name=nome_do_arquivo["name"],
                               lat=decimal(lat), lon=decimal(lon), alt=decimal(alt)))
    return pd.DataFrame(linhas)


def ler_medidas(arq: Path) -> pd.DataFrame:
    return pd.read_csv(arq, sep=";", skiprows=9, header=None, dtype=str, encoding="latin-1",
                       keep_default_na=False, usecols=range(1, 19))


def numerico(coluna: pd.Series) -> pd.Series:
    return pd.to_numeric(coluna.mask(coluna.isin(["", "-9999"])).str.replace(",", "."), errors="coerce")


def agregados() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ausentes, faixas, temp = [], [], []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        year = int(pasta.name)
        valores = {c: [] for c in MEASURE_COLUMNS}
        linhas, falta = 0, np.zeros(len(MEASURE_COLUMNS), dtype=int)
        dia, noite, rad_dia, rad_noite = 0, 0, 0, 0
        for arq in sorted(pasta.glob("*.CSV")):
            df = ler_medidas(arq)
            hora = df.pop(1).str.extract(r"(\d{2})")[0].astype(int)
            de_dia = hora.between(*figures.DAY_HOURS_UTC).to_numpy()
            de_noite = ((hora >= figures.NIGHT_HOURS_UTC[0]) | (hora <= figures.NIGHT_HOURS_UTC[1])).to_numpy()
            df.columns = MEASURE_COLUMNS
            linhas += len(df)
            falta += df.isin(["", "-9999"]).sum().to_numpy()
            sem_radiacao = df["c06"].isin(["", "-9999"]).to_numpy()
            dia += int(de_dia.sum())
            noite += int(de_noite.sum())
            rad_dia += int((sem_radiacao & de_dia).sum())
            rad_noite += int((sem_radiacao & de_noite).sum())
            numeros = {c: numerico(df[c]) for c in MEASURE_COLUMNS}
            for c in MEASURE_COLUMNS:
                valores[c].append(numeros[c].dropna().to_numpy())
            t = numeros["c07"]
            temp.append(dict(arquivo=arq.name, year=year, temp_media=t.mean(), cobertura=t.notna().mean()))
        for c, f in zip(MEASURE_COLUMNS, falta):
            if c == "c06":
                ausentes.append(dict(year=year, variavel="c06", linhas=dia, ausentes=rad_dia))
                ausentes.append(dict(year=year, variavel="c06n", linhas=noite, ausentes=rad_noite))
            else:
                ausentes.append(dict(year=year, variavel=c, linhas=linhas, ausentes=int(f)))
            v = np.concatenate(valores[c])
            if v.size == 0:
                print(f"no valid value at all: {figures.NOMES[c]} in {year}")
                faixas.append(dict(year=year, variavel=c, minimo=np.nan, p01=np.nan, mediana=np.nan, p99=np.nan, maximo=np.nan))
                continue
            p01, mediana, p99 = np.quantile(v, [0.01, 0.5, 0.99])
            faixas.append(dict(year=year, variavel=c, minimo=v.min(), p01=p01, mediana=mediana, p99=p99, maximo=v.max()))
    return pd.DataFrame(ausentes), pd.DataFrame(faixas), pd.DataFrame(temp)


def main() -> None:
    SAIDA.mkdir(exist_ok=True)
    est = estacoes()
    ausentes, faixas, temp = agregados()
    temp = temp.merge(est[["arquivo", "station_code", "alt"]], on="arquivo")
    print("expected, % of cells without a measure in the 16 measures other than radiation:", figures.gabarito_ausentes(ausentes))
    print("1.", figures.figura_posicoes(est, str(SAIDA / "1_posicoes.png")))
    print("2.", figures.figura_deslocamentos(est, str(SAIDA / "2_deslocamentos.png")))
    print("3.", figures.figura_ausentes(ausentes, str(SAIDA / "3_ausentes.png")))
    print("4.", figures.figura_valores_tipicos(faixas, str(SAIDA / "4_valores_tipicos.png")))
    print("5.", figures.figura_altitude_temperatura(temp, str(SAIDA / "5_altitude_temperatura.png")))
    faixas.to_csv(SAIDA / "faixas.csv", index=False)


if __name__ == "__main__":
    sys.exit(main())
