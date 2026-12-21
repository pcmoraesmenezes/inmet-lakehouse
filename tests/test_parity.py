from benchmarks.compare_parity import compare
from benchmarks.parity import METRICS, render
from benchmarks.queries import read_suite


def digests(**overrides):
    base = {q: (10, ["1.000", "10"]) for q in METRICS}
    base.update(overrides)
    return base


def test_every_query_of_the_suite_has_metrics_and_one_digest_row():
    assert set(METRICS) == set(read_suite())
    assert render("snowflake", "BR").count("AS digest") == 8


def test_snowflake_text_has_no_lake_prefix_and_sets_utc():
    sql = render("snowflake", "BR")
    assert "workspace." not in sql
    assert sql.index("USE DATABASE lakehouse;") < sql.index("ALTER SESSION SET TIMEZONE = 'UTC';") < sql.index("SELECT 'Q1'")


def test_equal_digests_match_and_float_noise_is_tolerated():
    assert compare(digests(), digests()) == []
    assert compare(digests(Q3=(10, ["123456.7891", "10"])), digests(Q3=(10, ["123456.7899", "10"]))) == []


def test_a_row_or_a_value_off_by_one_is_reported():
    assert compare(digests(), digests(Q2=(11, ["1.000", "10"])))
    assert compare(digests(), digests(Q5=(10, ["21.000", "10"])))
    assert compare(digests(), digests(Q6=(10, ["1.000", "9"])))
