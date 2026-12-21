from benchmarks.queries import read_suite, render


def test_snowflake_suite_has_the_eight_queries_on_unqualified_gold_tables():
    sql = render("snowflake", "BR")
    assert sql.count("-- Q") == len(read_suite()) == 8
    assert "workspace." not in sql
    assert "FROM gold.fact_measurement_hourly m JOIN gold.dim_station e" in sql


def test_snowflake_session_runs_in_utc_before_the_first_query():
    sql = render("snowflake", "BR")
    assert sql.index("ALTER SESSION SET TIMEZONE = 'UTC';") < sql.index("-- Q1")
    assert "SET TIME ZONE" not in sql


def test_scope_and_year_reach_the_snowflake_text():
    sql = render("snowflake", "MG", 2023)
    assert "e.state = 'MG'" in sql
    assert "'2023-01-01'" in sql
