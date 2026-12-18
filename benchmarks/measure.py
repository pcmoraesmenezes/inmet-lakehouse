"""Measurement loop and summary of the times of a query, the same for every engine."""
import math
import statistics
import time
from collections.abc import Callable

REPETITIONS = 10
LIMIT_S = 10.0
# With the first 3 runs above 60 s the verdict on the 10 s is settled; the others would only burn the machine.
STOP_AFTER = 3
STOP_S = 60.0


def percentile(times: list[float], p: float) -> float:
    """Nearest rank: with 10 runs, p95 is the worst time."""
    return sorted(times)[math.ceil(p * len(times)) - 1]


def summarize(times: list[float], timed_out: bool = False) -> dict:
    summary = {"execucoes": len(times), "times_s": [round(t, 3) for t in times], "timed_out": timed_out}
    if times:
        summary["p50_s"] = round(statistics.median(times), 3)
        summary["p95_s"] = round(percentile(times, 0.95), 3)
    summary["over_10s"] = timed_out or summary["p95_s"] > LIMIT_S
    return summary


def measure_query(execute_query: Callable[[], int], timeout: tuple[type[Exception], ...] = ()) -> dict:
    """Runs `executar` (which runs the query and returns the number of rows) up to REPETICOES times."""
    times, rows, timed_out = [], 0, False
    try:
        while len(times) < REPETITIONS:
            start = time.perf_counter()
            rows = execute_query()
            times.append(time.perf_counter() - start)
            if len(times) == STOP_AFTER and min(times) > STOP_S:
                break
    except timeout:
        timed_out = True
    return {"rows": rows, **summarize(times, timed_out)}
