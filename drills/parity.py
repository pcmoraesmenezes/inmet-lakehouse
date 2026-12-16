"""Confere se o Postgres, com as regras de linha da ouro, devolve o mesmo número de linhas que o lake em cada consulta.

Uso: PG_DB=inmet_br_ajustado python -m drills.parity benchmarks/results/lakehouse_MG.json benchmarks/results/lakehouse_BR.json
Sai com código 1 se alguma consulta divergir.
"""
import json
import sys
from pathlib import Path

from benchmarks.queries import ler_suite, montar
from core.contracts import carregar
from analysis.stations_outside_state import fora_da_uf
from warehouse.connection import abrir
from core.transform import MEASURE_COLUMNS


def origem_da_ouro(fora: list[tuple[str, int]]) -> str:
    # Mesma ordem da prata: anula a radiação acima do limite e só então descarta a linha sem nenhuma medida.
    # A ouro tira ainda a estação-ano fora da UF (docs/adr/001).
    limite = carregar("prata")["workspace.silver.measurement"]["regras"]["radiacao_max_kjm2"]
    colunas = [f"CASE WHEN {c} <= {limite} THEN {c} END AS {c}" if c == "radiation_kj_m2" else c for c in MEASURE_COLUMNS]
    excluir = ", ".join(f"('{station_code}', {year})" for station_code, year in fora)
    return (f"(SELECT * FROM (SELECT station_code, observed_at_utc, {', '.join(colunas)} FROM dw.medicao"
            f" WHERE (station_code, EXTRACT(YEAR FROM observed_at_utc)::int) NOT IN ({excluir})) t"
            f" WHERE num_nonnulls({', '.join(MEASURE_COLUMNS)}) > 0) m"
            " JOIN dw.estacao e ON e.station_code = m.station_code")


def main() -> int:
    lake = [json.loads(Path(caminho).read_text()) for caminho in sys.argv[1:]]
    fora = [(station_code, year) for (_, station_code, _), anos in fora_da_uf().items() for year, _ in anos]
    origem = origem_da_ouro(fora)
    divergencias = 0
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for medida in lake:
            for q, consulta in ler_suite().items():
                sql = montar(consulta["sql"], "postgres", medida["escopo"], medida["year"], origem=origem)
                cur.execute(f"SELECT count(*) FROM ({sql}) x")
                postgres, no_lake = cur.fetchone()[0], medida["consultas"][q]["linhas"]
                divergencias += postgres != no_lake
                print(f"{medida['escopo']} {q}: postgres {postgres}, lake {no_lake}, "
                      f"{'IGUAL' if postgres == no_lake else 'DIVERGE'}", flush=True)
    print(f"{len(fora)} estações-year fora da UF excluídas; {divergencias} divergência(s)")
    return 1 if divergencias else 0


if __name__ == "__main__":
    sys.exit(main())
