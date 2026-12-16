"""Bronze nacional: carrega todas as linhas dos CSV do Brasil, ano a ano, numa tabela Delta, sem converter nada."""
import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from analysis import expected_bronze_br
from ingest import extract_zip

RAW = "/Volumes/workspace/inmet/raw"
CSV_DIR = f"{RAW}/zips/csv_br"
TABELA = "workspace.bronze.inmet_lines"
YEARS = None
UF = None
COLUNAS = [f"c{i:02d}" for i in range(20)]
SCHEMA = StructType([StructField(c, StringType(), True) for c in COLUNAS])
# Valor que nunca aparece nos dados: sem ele o leitor trata campo vazio como nulo e a bronze perderia a diferenca entre vazio e ausente.
SENTINELA_NULO = "__sem_valor__"

spark = SparkSession.builder.getOrCreate()


def criar_tabela() -> None:
    colunas = ", ".join(f"{c} STRING" for c in COLUNAS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABELA} "
              f"(arquivo STRING, state STRING, year INT, ingested_at TIMESTAMP, {colunas}, sha256 STRING) USING DELTA")
    if "sha256" not in spark.table(TABELA).columns:
        spark.sql(f"ALTER TABLE {TABELA} ADD COLUMNS (sha256 STRING)")


def ler_ano(year: int, sha256: str):
    leitura = (
        spark.read.schema(SCHEMA)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .option("nullValue", SENTINELA_NULO)
        .csv(f"{CSV_DIR}/{year}/*.CSV")
    )
    arquivo = F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1)
    return leitura.select(
        arquivo.alias("arquivo"),
        F.regexp_extract(arquivo, r"^INMET_[A-Z]+_([A-Z]{2})_", 1).alias("state"),
        F.lit(year).alias("year"),
        F.current_timestamp().alias("ingested_at"),
        *COLUNAS,
        F.lit(sha256).alias("sha256"),
    )


def load_year(year: int, sha256: str, tentativas: int = 5, espera: int = 10) -> None:
    # O FUSE do volume confirma a escrita antes de o arquivo estar no storage na nuvem: um CSV
    # recem-extraido pode dar FAILED_READ_FILE nos executores. Espera e le o ano de novo ate propagar.
    for tentativa in range(1, tentativas + 1):
        try:
            (ler_ano(year, sha256).write.format("delta").mode("overwrite")
             .option("replaceWhere", f"year = {year}").saveAsTable(TABELA))
            return
        except Exception as e:
            if tentativa == tentativas or "FAILED_READ_FILE" not in str(e):
                raise
            print(f"{year}: leitura ainda nao propagou (tentativa {tentativa}/{tentativas}); "
                  f"nova leitura em {espera * tentativa}s")
            time.sleep(espera * tentativa)


def esperado(gabarito: dict, year: int) -> tuple[int, int]:
    g = gabarito[str(year)]
    if UF is None:
        return g["linhas"], g["por_uf"]["MG"]["linhas"]
    return g["por_uf"][UF]["linhas"], g["por_uf"][UF]["linhas"] if UF == "MG" else 0


def conferir_ano(year: int, gabarito: dict) -> bool:
    nos_csv = (spark.read.text(f"{CSV_DIR}/{year}/*.CSV")
               .filter(F.length(F.trim("value")) > 0).count())
    tabela = spark.table(TABELA).filter(F.col("year") == year)
    na_bronze, arquivos = tabela.count(), tabela.select("arquivo").distinct().count()
    em_mg = tabela.filter(F.col("state") == "MG").count()
    nos_zips, mg_nos_zips = esperado(gabarito, year)
    ok = na_bronze == nos_csv == nos_zips and em_mg == mg_nos_zips
    print(f"{year}: {na_bronze} linhas na bronze, {nos_csv} nos CSV, {nos_zips} nos zips, {arquivos} arquivos, "
          f"MG {em_mg} contra {mg_nos_zips}, {'OK' if ok else 'DIVERGE'}")
    return ok


def mostrar_cabecalhos(anos: list[int]) -> None:
    print("\ncabecalhos como vieram, por ano:")
    (spark.table(TABELA).filter(F.col("year").isin(anos) & F.col("c00").isin("DATA (YYYY-MM-DD)", "Data"))
     .groupBy("year", "c00", "c01").count().orderBy("year").show(truncate=False))


def rodar_ano(year: int, registro: dict, gabarito: dict) -> bool:
    # A extracao pula arquivo de mesmo tamanho: sobra de um zip anterior passaria por atual.
    shutil.rmtree(f"{CSV_DIR}/{year}", ignore_errors=True)
    extract_zip.extract_year(Path(RAW), year, registro, Path(CSV_DIR), UF)
    load_year(year, registro["sha256"])
    ok = conferir_ano(year, gabarito)
    if ok:
        shutil.rmtree(f"{CSV_DIR}/{year}")
    return ok


def main() -> None:
    criar_tabela()
    manifesto = extract_zip.read_manifest(Path(RAW))
    gabarito = json.loads(expected_bronze_br.SAIDA.read_text(encoding="utf-8"))
    anos = YEARS or sorted(manifesto)
    resultados = [rodar_ano(year, manifesto[year], gabarito) for year in anos]
    mostrar_cabecalhos(anos)
    if not all(resultados):
        raise SystemExit("a bronze diverge dos CSV ou dos zips em algum ano")


if __name__ == "__main__":
    main()
