"""Lê a suíte warehouse/sql/queries.sql e monta o SQL de cada consulta para um motor e um escopo."""
import re
import sys
from pathlib import Path

ARQUIVO = Path(__file__).resolve().parent.parent / "warehouse" / "sql" / "queries.sql"
ORIGENS = {
    "postgres": "dw.medicao m JOIN dw.estacao e ON e.station_code = m.station_code",
    "lakehouse": ("workspace.gold.fact_measurement_hourly m "
                  "JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk"),
}
ESCOPOS = {"MG": "AND e.state = 'MG'", "BR": ""}
CABECALHO = re.compile(r"^-- (Q\d): (.+?) \| consumidor: (.+)$", re.M)


def ler_suite(arquivo: Path = ARQUIVO) -> dict[str, dict]:
    suite = {}
    for trecho in re.split(r"(?m)^(?=-- Q\d:)", arquivo.read_text(encoding="utf-8")):
        cabecalho = CABECALHO.match(trecho)
        if cabecalho:
            sql = trecho[cabecalho.end():].strip().rstrip(";")
            suite[cabecalho[1]] = {"pergunta": cabecalho[2], "consumidor": cabecalho[3], "sql": sql}
    return suite


def montar(sql: str, motor: str, escopo: str, year: int = 2024, estacao: str = "A502", origem: str | None = None) -> str:
    return sql.format(origem=origem or ORIGENS[motor], escopo=ESCOPOS[escopo],
                      year=year, ano_seguinte=year + 1, estacao=estacao)


def renderizar(motor: str, escopo: str, year: int = 2024, estacao: str = "A502") -> str:
    blocos = [f"-- Gerado por benchmarks/queries.py ({motor}, {escopo}, {year}). Não editar: a fonte é warehouse/sql/queries.sql."]
    if motor == "lakehouse":
        blocos.append("SET TIME ZONE 'UTC';")
    for q, c in ler_suite().items():
        blocos.append(f"-- {q}: {c['pergunta']} | consumidor: {c['consumidor']}\n"
                      f"{montar(c['sql'], motor, escopo, year, estacao)};")
    return "\n\n".join(blocos) + "\n"


if __name__ == "__main__":
    print(renderizar(sys.argv[1], sys.argv[2], *(int(a) for a in sys.argv[3:4])), end="")
