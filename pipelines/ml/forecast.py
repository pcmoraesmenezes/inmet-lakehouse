"""Previsão de base em 2024: um modelo de árvores contra repetir a mesma hora de ontem."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F
from sklearn.ensemble import HistGradientBoostingRegressor

from core.forecast import mean_error

ATRIBUTOS = "workspace.gold.forecast_features"
ANOS_DE_TREINO = (2022, 2023)
ANO_DE_TESTE = 2024
LINHAS_DE_TREINO = 1_000_000
SEMENTE = 42
SEM_CLIMA = ["hora", "mes", "geracao_24h", "geracao_48h", "geracao_168h", "media_7_dias", "limite_24h"]
CLIMA = {"EOLIELÉTRICA": "vento_24h", "FOTOVOLTAICA": "radiacao_24h"}
COLUNAS = ["alvo", "unidade", *SEM_CLIMA]

spark = SparkSession.builder.getOrCreate()


def do_tipo(tipo: str):
    return spark.table(ATRIBUTOS).filter((F.col("tipo") == tipo) & F.col("geracao_24h").isNotNull())


def treino(tipo: str):
    # Hora com corte sai; hora em que o corte é desconhecido fica, porque não há como separar.
    quadro = do_tipo(tipo).filter(F.col("year").isin(*ANOS_DE_TREINO) & (F.coalesce("limite_no_alvo", F.lit(0)) == 0))
    total = quadro.count()
    if total > LINHAS_DE_TREINO:
        quadro = quadro.sample(fraction=LINHAS_DE_TREINO / total, seed=SEMENTE)
    return quadro.select(*COLUNAS, CLIMA[tipo]).toPandas()


def teste(tipo: str):
    # No teste só entra hora em que se sabe que não houve corte.
    return (do_tipo(tipo).filter((F.col("year") == ANO_DE_TESTE) & (F.col("limite_no_alvo") == 0))
            .select(*COLUNAS, CLIMA[tipo]).toPandas())


def avaliar(tipo: str):
    passado, futuro = treino(tipo), teste(tipo)
    variantes = {"modelo": [*SEM_CLIMA, CLIMA[tipo]], "modelo_sem_clima": SEM_CLIMA}
    for name, atributos in variantes.items():
        modelo = HistGradientBoostingRegressor(loss="absolute_error", max_iter=200, random_state=SEMENTE)
        modelo.fit(passado[atributos].astype(float), passado.alvo)
        futuro[name] = modelo.predict(futuro[atributos].astype(float)).clip(min=0)
    futuro = futuro.rename(columns={"geracao_24h": "mesma_hora_de_ontem"})
    print(f"\n{tipo}: treino com {len(passado)} horas, teste com {futuro.unidade.nunique()} usinas ou conjuntos")
    resultado = mean_error(futuro, ["mesma_hora_de_ontem", "media_7_dias", *variantes])
    print(resultado.to_string(index=False))
    return resultado


def main() -> None:
    for tipo in CLIMA:
        avaliar(tipo)


if __name__ == "__main__":
    main()
