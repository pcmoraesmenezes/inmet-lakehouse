"""Measurement loop and summary of the times of a query, the same for every engine."""
import math
import statistics
import time
from collections.abc import Callable

REPETICOES = 10
LIMITE_S = 10.0
# With the first 3 runs above 60 s the verdict on the 10 s is settled; the others would only burn the machine.
PARADA_APOS = 3
PARADA_S = 60.0


def percentil(tempos: list[float], p: float) -> float:
    """Nearest rank: with 10 runs, p95 is the worst time."""
    return sorted(tempos)[math.ceil(p * len(tempos)) - 1]


def resumir(tempos: list[float], estourou: bool = False) -> dict:
    resumo = {"execucoes": len(tempos), "tempos_s": [round(t, 3) for t in tempos], "estourou_timeout": estourou}
    if tempos:
        resumo["p50_s"] = round(statistics.median(tempos), 3)
        resumo["p95_s"] = round(percentil(tempos, 0.95), 3)
    resumo["passa_de_10s"] = estourou or resumo["p95_s"] > LIMITE_S
    return resumo


def medir_consulta(executar: Callable[[], int], timeout: tuple[type[Exception], ...] = ()) -> dict:
    """Runs `executar` (which runs the query and returns the number of rows) up to REPETICOES times."""
    tempos, linhas, estourou = [], 0, False
    try:
        while len(tempos) < REPETICOES:
            inicio = time.perf_counter()
            linhas = executar()
            tempos.append(time.perf_counter() - inicio)
            if len(tempos) == PARADA_APOS and min(tempos) > PARADA_S:
                break
    except timeout:
        estourou = True
    return {"linhas": linhas, **resumir(tempos, estourou)}
