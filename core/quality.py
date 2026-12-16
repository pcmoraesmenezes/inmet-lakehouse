"""Regras que uma medição precisa cumprir para ser publicada."""
from core.transform import MEASURE_COLUMNS

# Limites do que é fisicamente possível, largos de propósito: a prata inclui estação na Antártica.
LIMITS_BY_PREFIX = {
    "precip": (0, 200),
    "pressure": (500, 1100),
    # O teto é a radiação que chega ao topo da atmosfera em uma hora.
    "radiation": (0, 5000),
    "air_temp": (-90, 60),
    "temp": (-90, 60),
    "dew_point": (-90, 60),
    "humidity": (0, 100),
    "wind_direction": (0, 360),
    "wind_gust": (0, 120),
    "wind_speed": (0, 100),
}
# Acima disso o problema é do arquivo inteiro, e publicar o que sobrou apagaria um ano bom.
MAX_QUARANTINE_FRACTION = 0.01


def limites(coluna: str) -> tuple[int, int]:
    return next(faixa for prefixo, faixa in LIMITS_BY_PREFIX.items() if coluna.startswith(prefixo))


def in_range_rule(coluna: str) -> str:
    # CHECK do Delta conta nulo como violação, e medida ausente é válida.
    minimo, maximo = limites(coluna)
    return f"{coluna} IS NULL OR {coluna} BETWEEN {minimo} AND {maximo}"


RULES = {"sem_codigo": "station_code IS NOT NULL AND station_code <> ''",
          **{f"faixa_{coluna}": in_range_rule(coluna) for coluna in MEASURE_COLUMNS}}
