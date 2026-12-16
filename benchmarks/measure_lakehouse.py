"""Measures the lakehouse with the same tests as benchmarks/measure_warehouse.py and measure_schema_change.py, on a scratch copy of the fact."""
import threading
import time

from pyspark.sql import SparkSession, functions as F

FACT = "workspace.gold.fact_measurement_hourly"
DIM_STATION = "workspace.gold.dim_station"
MEASUREMENT = "workspace.silver.measurement"
SCRATCH_COPY = "workspace.ops.fact_scratch_copy"
YEAR, STATION, DAY = 2025, "A502", "2025-03-15"
REPETITIONS = 3
READER_WAIT_S = 1.0

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def timed(function) -> tuple[object, float]:
    start = time.perf_counter()
    result = function()
    return result, time.perf_counter() - start


def measure_time(label: str, sql: str) -> float:
    start = time.perf_counter()
    try:
        spark.sql(sql).collect()
        result = f"{time.perf_counter() - start:.2f} s"
    except Exception as error:
        result = f"failed in {time.perf_counter() - start:.2f} s: {str(error).splitlines()[0][:160]}"
    print(f"{label}: {result}")
    return time.perf_counter() - start


def size_of(table_name: str) -> str:
    d = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    return f"{d.sizeInBytes / 1024 ** 2:.0f} MB in {d.numFiles} files"


def day_query(table_name: str, station_sk: int | None = None) -> list[float]:
    condition_sql = f"observed_at_utc >= '{DAY}' AND observed_at_utc < date_add('{DAY}', 1)"
    if station_sk is not None:
        condition_sql += f" AND station_sk = {station_sk}"
    return [timed(lambda: spark.sql(f"SELECT count(*) FROM {table_name} WHERE {condition_sql}").collect())[1]
            for _ in range(REPETITIONS)]


def format_times(times: list[float]) -> str:
    return ", ".join(f"{t:.2f} s" for t in times)


def reprocess_station(station_sk: int) -> int:
    spark.sql(f"DELETE FROM {SCRATCH_COPY} WHERE station_sk = {station_sk} AND year = {YEAR}")
    new_stations = spark.sql(f"SELECT * FROM {FACT} WHERE station_sk = {station_sk} AND year = {YEAR}")
    new_stations.write.format("delta").mode("append").saveAsTable(SCRATCH_COPY)
    return new_stations.count()


def reprocess_year() -> int:
    """The smallest unit of the real pipeline: a whole year, swapped by replaceWhere."""
    year = spark.table(FACT).filter(F.col("year") == YEAR)
    year.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {YEAR}").saveAsTable(SCRATCH_COPY)
    return year.count()


def type_change_with_reader(station_sk: int) -> None:
    wait: list[float] = []

    def reader() -> None:
        time.sleep(READER_WAIT_S)
        wait.append(timed(lambda: spark.sql(f"SELECT count(*) FROM {SCRATCH_COPY} WHERE station_sk = {station_sk}").collect())[1])

    thread = threading.Thread(target=reader)
    thread.start()
    measure_time("ALTER COLUMN pressure_mb TYPE float, path to_native (narrow the type)",
          f"ALTER TABLE {SCRATCH_COPY} ALTER COLUMN pressure_mb TYPE float")
    _, rewrite = timed(lambda: spark.table(SCRATCH_COPY).withColumn("pressure_mb", F.col("pressure_mb").cast("float"))
                               .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SCRATCH_COPY))
    thread.join()
    print(f"ALTER COLUMN pressure_mb TYPE float, reescrevendo a table_name com cast: {rewrite:.2f} s")
    print(f"  query for 1 station issued 1 s after the start waited {wait[0]:.2f} s")


def main() -> None:
    sk = spark.sql(f"SELECT station_sk FROM {DIM_STATION} WHERE station_code = '{STATION}' AND {YEAR} BETWEEN first_year AND last_year").first().station_sk
    rows = spark.table(FACT).count()
    print(f"fact: {rows} rows, {size_of(FACT)}, year {YEAR}, station {STATION} (station_sk {sk}), day {DAY}")

    spark.sql(f"DROP TABLE IF EXISTS {SCRATCH_COPY}")
    try:
        measure_time("copy the fact to the test table (DEEP CLONE)",
              f"CREATE TABLE {SCRATCH_COPY} DEEP CLONE {FACT} TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'false')")
        spark.sql(f"ALTER TABLE {SCRATCH_COPY} DISABLE PREDICTIVE OPTIMIZATION")
        print(f"size of the copy: {size_of(SCRATCH_COPY)}")

        print(f"1 day query, all stations: {format_times(day_query(SCRATCH_COPY))} (the 1st includes startup)")
        print(f"1 day query, 1 station: {format_times(day_query(SCRATCH_COPY, sk))}")

        written_rows, t = timed(lambda: reprocess_station(sk))
        print(f"reprocess {STATION} of {YEAR} (DELETE and append): {written_rows} rows, {t:.2f} s")
        written_rows, t = timed(reprocess_year)
        print(f"reprocess the whole year {YEAR} by replaceWhere (the smallest unit of the pipeline): {written_rows} rows, {t:.2f} s")

        start = time.perf_counter()
        spark.sql(f"DELETE FROM {SCRATCH_COPY} WHERE station_sk = {sk} AND observed_at_utc >= '{DAY}' AND observed_at_utc < date_add('{DAY}', 1)")
        print(f"DELETE de 1 day da {STATION}: {(time.perf_counter() - start) * 1000:.0f} ms")
        for attempt in range(5):
            try:
                spark.sql(f"RESTORE TABLE {SCRATCH_COPY} TO VERSION AS OF 0").collect()
                break
            except Exception as error:
                if "DELTA_CONCURRENT_WRITE" not in str(error) or attempt == 4:
                    raise

        measure_time("ADD COLUMN new_sensor float (nulls the old rows)", f"ALTER TABLE {SCRATCH_COPY} ADD COLUMN new_sensor float")
        measure_time("ADD COLUMN flag smallint NOT NULL DEFAULT 0", f"ALTER TABLE {SCRATCH_COPY} ADD COLUMN flag smallint NOT NULL DEFAULT 0")
        type_change_with_reader(sk)
        measure_time("ADD CONSTRAINT CHECK (precip_mm >= 0) validating the rows",
              f"ALTER TABLE {SCRATCH_COPY} ADD CONSTRAINT precip_not_negative CHECK (precip_mm >= 0)")
        before = size_of(SCRATCH_COPY)
        measure_time("UPDATE new_sensor = 0 em all_rows as rows (preencher o historico)", f"UPDATE {SCRATCH_COPY} SET new_sensor = 0")
        print(f"size_of before e after do UPDATE: {before} e {size_of(SCRATCH_COPY)}")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {SCRATCH_COPY}")
    print(f"copy removed: {not spark.catalog.tableExists(SCRATCH_COPY)}")
    print(f"fact intocada: {spark.table(FACT).count() == rows}")


if __name__ == "__main__":
    main()
