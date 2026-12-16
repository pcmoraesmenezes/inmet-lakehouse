"""Laço de medição e resumo dos tempos de uma consulta, igual para todos os motores."""
import math
import statistics
import time
from collections.abc import Callable

REPETICOES = 10
LIMITE_S = 10.0
# Com as 3 primeiras execuções acima de 60 s o veredito sobre os 10 s já está dado; as outras só gastariam a máquina.
PARADA_APOS = 3
PARADA_S = 60.0


def percentil(tempos: list[float], p: float) -> float:
    """Posto mais próximo: com 10 execuções, o p95 é o pior tempo."""
    return sorted(tempos)[math.ceil(p * len(tempos)) - 1]


def resumir(tempos: list[float], estourou: bool = False) -> dict:
    resumo = {"execucoes": len(tempos), "tempos_s": [round(t, 3) for t in tempos], "estourou_timeout": estourou}
    if tempos:
        resumo["p50_s"] = round(statistics.median(tempos), 3)
        resumo["p95_s"] = round(percentil(tempos, 0.95), 3)
    resumo["passa_de_10s"] = estourou or resumo["p95_s"] > LIMITE_S
    return resumo


def medir_consulta(executar: Callable[[], int], timeout: tuple[type[Exception], ...] = ()) -> dict:
    """Roda `executar` (que executa a consulta e devolve o número de linhas) até REPETICOES vezes."""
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
