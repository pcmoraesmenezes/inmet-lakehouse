"""Um tick do agendador: entrega ao DW o proximo ano de MG, simulando a publicacao anual do INMET."""
import sys
import time
from datetime import datetime

from warehouse.connection import abrir
from core.source_files import MG_CSV_DIR
from warehouse.run import load_year


def next_year(ctl) -> int | None:
    anos = sorted(int(p.name) for p in MG_CSV_DIR.iterdir() if p.is_dir())
    concluidos = {a for (a,) in ctl.execute("SELECT year FROM dw.entrega WHERE concluida_em IS NOT NULL")}
    return next((a for a in anos if a not in concluidos), None)


def main() -> int:
    agora = datetime.now().astimezone().isoformat(timespec="seconds")
    with abrir() as dw, abrir(autocommit=True) as ctl:
        year = next_year(ctl)
        if year is None:
            print(f"{agora} nada a entregar")
            return 0
        ctl.execute("INSERT INTO dw.entrega (year) VALUES (%s) ON CONFLICT (year) DO NOTHING", (year,))
        inicio = time.perf_counter()
        try:
            arquivos, total = load_year(dw, ctl, year)
        except Exception as erro:
            print(f"{agora} entrega de {year} falhou, tenta de novo no proximo tick: {type(erro).__name__}: {erro}")
            return 1
        ctl.execute("UPDATE dw.entrega SET concluida_em = now() WHERE year = %s", (year,))
        print(f"{agora} entrega de {year} concluida: {arquivos} arquivos, {total} linhas, {time.perf_counter() - inicio:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
