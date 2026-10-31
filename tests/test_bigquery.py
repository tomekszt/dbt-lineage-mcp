"""BigQuery quoting (`project`.`dataset`.`table` and `project.dataset.table`) and star EXCEPT."""

import pytest

from dbt_lineage_mcp.lineage import LineageEngine
from dbt_lineage_mcp.manifest import Project

PROJECT_ID = "my-project-123"


def model(name, sql, deps, schema):
    return {
        "unique_id": f"model.p.{name}",
        "resource_type": "model",
        "name": name,
        "database": PROJECT_ID,
        "schema": schema,
        "alias": name,
        "relation_name": f"`{PROJECT_ID}`.`{schema}`.`{name}`",
        "compiled_code": sql,
        "depends_on": {"nodes": deps},
    }


@pytest.fixture
def engine():
    events = {
        "unique_id": "source.p.shop.events",
        "resource_type": "source",
        "name": "events",
        "source_name": "shop",
        "database": PROJECT_ID,
        "schema": "raw",
        "identifier": "events",
        "columns": {c: {"name": c} for c in ("event_id", "user_id", "event_ts")},
    }
    stg = model(
        "stg_events",
        f"select * except(event_ts), date(event_ts) as event_date from `{PROJECT_ID}`.`raw`.`events`",
        ["source.p.shop.events"],
        "staging",
    )
    daily = model(
        "daily_users",
        f"select event_date, count(distinct user_id) as dau "
        f"from `{PROJECT_ID}.staging.stg_events` group by 1",
        ["model.p.stg_events"],
        "marts",
    )
    manifest = {
        "metadata": {"adapter_type": "bigquery"},
        "nodes": {n["unique_id"]: n for n in (stg, daily)},
        "sources": {events["unique_id"]: events},
    }
    return LineageEngine(Project(manifest))


def test_upstream_across_both_quoting_styles(engine):
    result = engine.upstream("daily_users", "dau")
    assert [(e["model"], e["source"], e["source_column"], e["transformation"]) for e in result["edges"]] == [
        ("daily_users", "stg_events", "user_id", "aggregated"),
        ("stg_events", "shop.events", "user_id", "pass_through"),
    ]
    assert result["untraced"] == []


def test_star_except_and_derived_column(engine):
    assert engine.known_columns("model.p.stg_events") == ["event_id", "user_id", "event_date"]
    result = engine.upstream("daily_users", "event_date")
    assert result["edges"][-1]["source_column"] == "event_ts"
    assert result["edges"][-1]["transformation"] == "transformed"
