import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SESSION_MEMBERS = {"catalog", "conf", "createDataFrame", "read", "sql", "table"}


def test_every_spark_session_member_exists():
    # The notebooks only run on Databricks, so a renamed member of the session is not caught by any other test.
    unknown = {
        f"{path.relative_to(ROOT)}: spark.{member}"
        for path in ROOT.rglob("*.py")
        if ".venv" not in path.parts and path != Path(__file__).resolve()
        for member in re.findall(r"\bspark\.(\w+)", path.read_text(encoding="utf-8"))
        if member not in SESSION_MEMBERS
    }
    assert not unknown, sorted(unknown)
