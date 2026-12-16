"""Regras que uma medição precisa cumprir para ser publicada."""
from core.transform import COLUNAS_MEDIDA

# Limites do que é fisicamente possível, largos de propósito: a prata inclui estação na Antártica.
LIMITES_POR_PREFIXO = {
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
FRACAO_MAXIMA_EM_QUARENTENA = 0.01


def limites(coluna: str) -> tuple[int, int]:
    return next(faixa for prefixo, faixa in LIMITES_POR_PREFIXO.items() if coluna.startswith(prefixo))


def na_faixa(coluna: str) -> str:
    # CHECK do Delta conta nulo como violação, e medida ausente é válida.
    minimo, maximo = limites(coluna)
    return f"{coluna} IS NULL OR {coluna} BETWEEN {minimo} AND {maximo}"


REGRAS = {"sem_codigo": "cod IS NOT NULL AND cod <> ''",
          **{f"faixa_{coluna}": na_faixa(coluna) for coluna in COLUNAS_MEDIDA}}
