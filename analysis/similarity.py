"""How alike two INMET stations are as distance grows, without the daily and seasonal cycle.

Reads the tuned Postgres. Usage: PG_DB=inmet_br_tuned uv run --group analise --env-file .env python -m analysis.similarity
"""
import io
import json
from pathlib import Path

import numpy as np
import pandas as pd

from core.proximity import distances_km

ANO = 2024
FAIXAS_KM = [0, 25, 50, 75, 100, 150, 200]
HORAS_EM_COMUM = 2000
DIAS_EM_COMUM = 180
SAIDA = Path(__file__).resolve().parent.parent / "benchmarks" / "results" / f"semelhanca_estacoes_{ANO}.json"


def sem_ciclo(quadro: pd.DataFrame) -> pd.DataFrame:
    """Removes the mean of each station per month and hour: what is left is the weather of that day."""
    return quadro - quadro.groupby([quadro.index.month, quadro.index.hour]).transform("mean")


def por_dia(quadro: pd.DataFrame, horas_minimas: int) -> pd.DataFrame:
    dias = quadro.groupby(quadro.index.normalize())
    media = dias.mean().where(dias.count() >= horas_minimas)
    return media - media.groupby(media.index.month).transform("mean")


def por_faixa(correlacao: pd.DataFrame, locais: pd.DataFrame) -> list[dict]:
    codigos = correlacao.columns
    lat, lon = locais.lat[codigos].to_numpy(float), locais.lon[codigos].to_numpy(float)
    matriz = correlacao.to_numpy()
    pares = [(distances_km(lat[i], lon[i], lat[i + 1:], lon[i + 1:]), matriz[i, i + 1:]) for i in range(len(codigos) - 1)]
    km = np.concatenate([p[0] for p in pares])
    r = np.concatenate([p[1] for p in pares])
    resultado = []
    for de, ate in zip(FAIXAS_KM, FAIXAS_KM[1:]):
        in_range_rule = r[(km > de) & (km <= ate) & ~np.isnan(r)]
        if len(in_range_rule):
            resultado.append({"de_km": de, "ate_km": ate, "pares": int(len(in_range_rule)),
                              "mediana": round(float(np.median(in_range_rule)), 2),
                              "quartil_baixo": round(float(np.quantile(in_range_rule, 0.25)), 2)})
    return resultado


def ler(consulta: str) -> pd.DataFrame:
    from warehouse import connection

    texto = io.BytesIO()
    with connection.abrir() as banco, banco.cursor().copy(f"COPY ({consulta}) TO STDOUT WITH CSV HEADER") as copia:
        for bloco in copia:
            texto.write(bloco)
    texto.seek(0)
    return pd.read_csv(texto)


def main() -> None:
    medicoes = ler("SELECT station_code, observed_at_utc, wind_speed_ms, radiation_kj_m2 FROM dw.medicao "
                   f"WHERE observed_at_utc >= '{ANO}-01-01' AND observed_at_utc < '{ANO + 1}-01-01'")
    medicoes["observed_at_utc"] = pd.to_datetime(medicoes.observed_at_utc)
    locais = ler("SELECT station_code, latitude AS lat, longitude AS lon FROM dw.estacao").set_index("station_code")

    resultado = {"year": ANO}
    # Daytime radiation only: the zeroed night would make every pair look alike.
    radiacao = medicoes.radiation_kj_m2.where((medicoes.radiation_kj_m2 > 0) & (medicoes.radiation_kj_m2 <= 5000))
    for name, valores, horas_do_dia in (("vento", medicoes.wind_speed_ms, 18), ("radiacao", radiacao, 10)):
        quadro = (medicoes.assign(valor=valores)
                  .pivot(index="observed_at_utc", columns="station_code", values="valor").astype("float32"))
        quadro = quadro.loc[:, quadro.count() >= HORAS_EM_COMUM]
        quadro = quadro[quadro.columns.intersection(locais.index)]
        resultado[name] = {
            "estacoes": int(quadro.shape[1]),
            "hora": por_faixa(sem_ciclo(quadro).corr(min_periods=HORAS_EM_COMUM), locais),
            "dia": por_faixa(por_dia(quadro, horas_do_dia).corr(min_periods=DIAS_EM_COMUM), locais),
        }
        for escala in ("hora", "dia"):
            print(f"{name}, correlation by {escala}, {resultado[name]['estacoes']} stations")
            print(pd.DataFrame(resultado[name][escala]).to_string(index=False), flush=True)
    SAIDA.write_text(json.dumps(resultado, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
