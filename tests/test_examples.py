"""The examples in examples/ run as they are, against the test stores.

They are what the documentation shows, so they must not rot: each runs as a
script with the stores pointed at this run's own schema and database.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


@pytest.fixture
def env(pg_dsn: str, pg_schema: str, clickhouse_dsn: str, drevo_bolt_dsn: str) -> dict[str, str]:
    sep = "&" if "?" in pg_dsn else "?"
    pg = f"{pg_dsn}{sep}schema={pg_schema}"
    return {
        **os.environ,
        "RHIZODAT_PG": pg,
        "RHIZODAT_JOURNAL": pg,
        "RHIZODAT_CLICKHOUSE": clickhouse_dsn,
        "RHIZODAT_GRAPH": drevo_bolt_dsn,
    }


def run(script: str, env: dict[str, str]) -> list[str]:
    done = subprocess.run(
        [sys.executable, str(EXAMPLES / script)],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.splitlines()


def test_quickstart(env: dict[str, str]) -> None:
    assert run("quickstart.py", env) == ["paid", "new", "['new', 'paid']"]


def test_transactions(env: dict[str, str]) -> None:
    [line] = run("transactions.py", env)
    assert line.startswith("claimed task ")


def test_bitemporal(env: dict[str, str]) -> None:
    assert run("bitemporal.py", env) == ["10.00 8.00 10.00", "10.00"]


def test_training_data_shows_the_leak(env: dict[str, str]) -> None:
    assert run("training_data.py", env) == [
        "200 bugs, 80 reopened",
        "point-in-time features: accuracy 0.68",
        "latest versions: accuracy 0.87 offline, 0.68 at close time",
    ]


def test_migrate_twice(env: dict[str, str]) -> None:
    first = run("migrate.py", env)
    assert first[0] == "applied (1, 2), already ()"
    assert [line.split()[:2] for line in first[1:]] == [["1", "tasks"], ["2", "points"]]
    assert run("migrate.py", env)[0] == "applied (), already (1, 2)"


def test_import_csv(env: dict[str, str]) -> None:
    out = run("import_csv.py", env)
    assert out[0] == "100 rows, migration 1"
    assert "  channel: string (low cardinality)" in out


def test_the_readme_shows_the_quickstart_as_it_is() -> None:
    """Every line of the README's Python block is a line of examples/quickstart.py."""
    readme = (EXAMPLES.parent / "README.md").read_text()
    block = readme.split("```python\n", 1)[1].split("```", 1)[0]
    script = {line.strip() for line in (EXAMPLES / "quickstart.py").read_text().splitlines()}
    missing = [line for line in block.splitlines() if line.strip() and line.strip() not in script]
    assert missing == []


# --- recipes: CPU models on the scenarios (#141) -------------------------------------------


def test_bug_priority_recipe(env: dict[str, str]) -> None:
    assert run("bug_priority.py", env) == [
        "400 bugs; macro-F1 on the last 100",
        "always low: 0.18",
        "titles as reported: 0.93",
        "latest titles: 0.95 offline, 0.57 at triage",
    ]


def test_telemetry_anomalies_recipe(env: dict[str, str]) -> None:
    assert run("telemetry_anomalies.py", env) == [
        "ClickHouse STL + Tukey: 12 of 12 CPU spikes, 4 other hours flagged",
        "Isolation Forest on the last 48 hours: 5 of 6 slow hours, 2 of 3 spikes,"
        " 3 other hours flagged",
    ]


def test_task_slip_recipe(env: dict[str, str]) -> None:
    assert run("task_slip.py", env) == [
        "240 tasks, 127 slipped; scored on the last 80",
        "graph as planned: ROC AUC 0.95, accuracy 0.94",
        "latest graph, offline: ROC AUC 0.98, accuracy 0.99",
        "latest graph, at planning: ROC AUC 0.95, accuracy 0.71",
    ]


def test_demand_forecast_recipe(env: dict[str, str]) -> None:
    assert run("demand_forecast.py", env) == [
        "4 SKUs, 70 days of history, 14 days forecast",
        "AutoETS: MAE 4.2 (6% of mean demand)",
        "seasonal naive: MAE 4.3",
        "56 forecast rows written by statsforecast-AutoETS(season=7)",
    ]


def test_story_characters_recipe(env: dict[str, str]) -> None:
    assert run("story_characters.py", env) == [
        "6 chapters, 12 appearances in the author's cast",
        "spacy/en_core_web_sm@3.8.0: precision 0.92, recall 0.92",
        "12 APPEARS_IN edges proposed for review",
    ]


def test_duplicate_bugs_recipe(env: dict[str, str]) -> None:
    from rhizodat_embed_local import MINILM, OnnxEmbedder

    download = os.environ.get("RHIZODAT_EMBED_DOWNLOAD") == "1"
    try:
        OnnxEmbedder(MINILM, download=download).embed(["warm up"])
    except FileNotFoundError:
        pytest.skip("all-MiniLM-L6-v2 is not downloaded: set RHIZODAT_EMBED_DOWNLOAD=1")
    assert run("duplicate_bugs.py", env) == [
        "40 new reports, each a duplicate of one filed issue",
        "hash-384: 10 matched",
        "sentence-transformers/all-MiniLM-L6-v2: 39 matched",
        "as of the switch, issue 1 still had its hash-384 vector",
    ]
