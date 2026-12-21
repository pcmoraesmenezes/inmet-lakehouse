from benchmarks.queries import read_suite, render


def test_snowflake_suite_has_the_eight_queries_on_unqualified_gold_tables():
    sql = render("snowflake", "BR")
    assert sql.count("-- Q") == len(read_suite()) == 8
    assert "workspace." not in sql
    assert "FROM gold.fact_measurement_hourly m JOIN gold.dim_station e" in sql


def test_snowflake_session_picks_role_database_and_utc_before_the_first_query():
    sql = render("snowflake", "BR")
    first_query = sql.index("-- Q1")
    for statement in ("USE ROLE analyst;", "USE DATABASE lakehouse;", "ALTER SESSION SET TIMEZONE = 'UTC';"):
        assert sql.index(statement) < first_query
    assert "SET TIME ZONE" not in sql


def test_scope_and_year_reach_the_snowflake_text():
    sql = render("snowflake", "MG", 2023)
    assert "e.state = 'MG'" in sql
    assert "'2023-01-01'" in sql


def test_the_top_stations_query_puts_missing_means_last():
    assert "DESC NULLS LAST" in read_suite()["Q1"]["sql"]
