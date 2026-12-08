"""Confere se o Postgres, com as regras de linha da ouro, devolve o mesmo número de linhas que o lake em cada consulta.

Uso: PG_DB=inmet_br_ajustado python -m analise.paridade analise/medidas/lakehouse_MG.json analise/medidas/lakehouse_BR.json
Sai com código 1 se alguma consulta divergir.
"""
import json
import sys
from pathlib import Path

from analise.consultas import ler_suite, montar
from analise.estacoes_fora_da_uf import fora_da_uf
from etl.conexao import abrir

MEDIDAS = ("precip_mm", "pressao_mb", "pressao_max_mb", "pressao_min_mb", "radiacao_kjm2", "temp_ar_c",
           "temp_orvalho_c", "temp_max_c", "temp_min_c", "temp_orvalho_max_c", "temp_orvalho_min_c",
           "umid_max_pct", "umid_min_pct", "umid_pct", "vento_dir_gr", "vento_rajada_ms", "vento_vel_ms")


def origem_da_ouro(fora: list[tuple[str, int]]) -> str:
    # A prata descarta a linha sem nenhuma medida e a ouro tira a estação-ano fora da UF (docs/adr/001).
    excluir = ", ".join(f"('{cod}', {ano})" for cod, ano in fora)
    return (f"(SELECT * FROM dw.medicao WHERE num_nonnulls({', '.join(MEDIDAS)}) > 0"
            f" AND (cod, EXTRACT(YEAR FROM data_hora_utc)::int) NOT IN ({excluir})) m"
            " JOIN dw.estacao e ON e.cod = m.cod")


def main() -> int:
    lake = [json.loads(Path(caminho).read_text()) for caminho in sys.argv[1:]]
    fora = [(cod, ano) for (_, cod, _), anos in fora_da_uf().items() for ano, _ in anos]
    origem = origem_da_ouro(fora)
    divergencias = 0
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for medida in lake:
            for q, consulta in ler_suite().items():
                sql = montar(consulta["sql"], "postgres", medida["escopo"], medida["ano"], origem=origem)
                cur.execute(f"SELECT count(*) FROM ({sql}) x")
                postgres, no_lake = cur.fetchone()[0], medida["consultas"][q]["linhas"]
                divergencias += postgres != no_lake
                print(f"{medida['escopo']} {q}: postgres {postgres}, lake {no_lake}, "
                      f"{'IGUAL' if postgres == no_lake else 'DIVERGE'}", flush=True)
    print(f"{len(fora)} estações-ano fora da UF excluídas; {divergencias} divergência(s)")
    return 1 if divergencias else 0


if __name__ == "__main__":
    sys.exit(main())
