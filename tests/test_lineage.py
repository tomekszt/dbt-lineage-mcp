import pytest

from dbt_lineage_mcp.lineage import LineageEngine, table_lineage


def edge_set(result, consumer_key="model"):
    return {
        (e[consumer_key], e["column"], e["source"], e["source_column"], e["transformation"])
        for e in result["edges"]
    }


# -- table lineage -----------------------------------------------------------


def test_table_lineage_upstream(project):
    result = table_lineage(project, "customers", direction="upstream")
    names = {n["name"]: n["distance"] for n in result["upstream"]}
    assert names == {
        "stg_customers": 1,
        "stg_orders": 1,
        "stg_payments": 1,
        "jaffle_shop.raw_customers": 2,
        "jaffle_shop.raw_orders": 2,
        "stripe.raw_payments": 2,
    }
    assert "downstream" not in result


def test_table_lineage_downstream_reaches_exposure(project):
    result = table_lineage(project, "stripe.raw_payments", direction="downstream")
    assert result["downstream_exposures"] == ["weekly_dashboard"]


def test_table_lineage_max_depth(project):
    result = table_lineage(project, "customers", direction="upstream", max_depth=1)
    assert {n["distance"] for n in result["upstream"]} == {1}


# -- upstream column lineage -------------------------------------------------


def test_upstream_through_aggregation_and_transformation(project):
    result = LineageEngine(project).upstream("customers", "customer_lifetime_value")
    assert edge_set(result) == {
        ("customers", "customer_lifetime_value", "stg_payments", "amount", "aggregated"),
        ("stg_payments", "amount", "stripe.raw_payments", "amount", "transformed"),
    }
    assert result["origins"] == [
        {
            "unique_id": "source.jaffle.stripe.raw_payments",
            "name": "stripe.raw_payments",
            "resource_type": "source",
            "relation": '"jaffle"."raw"."raw_payments"',
            "column": "amount",
        }
    ]
    assert result["untraced"] == []


def test_upstream_rename_through_documented_source(project):
    result = LineageEngine(project).upstream("customers", "customer_id")
    assert edge_set(result) == {
        ("customers", "customer_id", "stg_customers", "customer_id", "pass_through"),
        ("stg_customers", "customer_id", "jaffle_shop.raw_customers", "id", "renamed"),
    }


def test_upstream_star_without_schema_is_untraced(project):
    result = LineageEngine(project).upstream("orders", "customer_id")
    assert edge_set(result) == {
        ("orders", "customer_id", "stg_orders", "customer_id", "pass_through"),
    }
    [untraced] = result["untraced"]
    assert untraced["model"] == "stg_orders"
    assert untraced["likely_source"] == "jaffle_shop.raw_orders"
    assert untraced["assumed_column"] == "user_id"
    assert "compiled_sql_excerpt" in untraced


def test_upstream_star_with_catalog_is_traced(project_with_catalog):
    result = LineageEngine(project_with_catalog).upstream("orders", "customer_id")
    assert ("stg_orders", "customer_id", "jaffle_shop.raw_orders", "user_id", "renamed") in edge_set(result)
    assert result["untraced"] == []


def test_upstream_constant_column(project):
    result = LineageEngine(project).upstream("customers", "loaded_at")
    assert result["edges"] == []
    assert result["constants"] == [{"model": "customers", "column": "loaded_at"}]


def test_upstream_unknown_column_lists_known_columns(project):
    with pytest.raises(ValueError, match="Known columns: customer_id"):
        LineageEngine(project).upstream("customers", "nope")


def test_upstream_missing_compiled_sql_is_untraced(manifest):
    from dbt_lineage_mcp.manifest import Project

    manifest["nodes"]["model.jaffle.stg_payments"]["compiled_code"] = None
    result = LineageEngine(Project(manifest)).upstream("orders", "amount")
    [untraced] = result["untraced"]
    assert "stg_payments has no compiled SQL" in untraced["reason"]
    assert untraced["likely_source"] == "stg_payments"
    assert untraced["assumed_column"] == "amount"


def test_upstream_max_depth_truncates(project):
    result = LineageEngine(project).upstream("customers", "customer_lifetime_value", max_depth=1)
    assert result["truncated_at_max_depth"] == [{"model": "stg_payments", "column": "amount"}]


# -- downstream column lineage -----------------------------------------------


def downstream_edges(result):
    return {(e["model"], e["column"], e["consumer"], e["consumer_column"], e["transformation"])
            for e in result["edges"]}


def test_downstream_fans_out_with_transformations(project):
    result = LineageEngine(project).downstream("stg_payments", "amount")
    assert downstream_edges(result) == {
        ("stg_payments", "amount", "customers", "customer_lifetime_value", "aggregated"),
        ("stg_payments", "amount", "orders", "credit_card_amount", "aggregated"),
        ("stg_payments", "amount", "orders", "amount", "aggregated"),
    }
    assert {"model": "stg_payments", "column": "amount", "consumer": "orders",
            "used_in": "filter"} in result["used_in_joins_filters_grouping"]
    [exposure] = result["exposures"]
    assert exposure["name"] == "weekly_dashboard"
    assert set(exposure["via"]) == {"customers.customer_lifetime_value", "orders.credit_card_amount",
                                    "orders.amount"}


def test_downstream_from_source_spans_layers(project):
    result = LineageEngine(project).downstream("stripe.raw_payments", "amount")
    consumers = {(e["consumer"], e["consumer_column"]) for e in result["edges"]}
    assert ("stg_payments", "amount") in consumers
    assert ("customers", "customer_lifetime_value") in consumers


def test_downstream_join_and_group_by_usage(project):
    result = LineageEngine(project).downstream("stg_orders", "customer_id")
    usage = {(r["consumer"], r["used_in"]) for r in result["used_in_joins_filters_grouping"]}
    assert ("customers", "group_by") in usage
    assert ("customers", "join") in usage
    assert ("orders", "customer_id") in {(e["consumer"], e["consumer_column"]) for e in result["edges"]}


def test_downstream_column_used_only_in_a_condition(project):
    result = LineageEngine(project).downstream("stg_payments", "payment_method")
    assert downstream_edges(result) == {
        ("stg_payments", "payment_method", "orders", "credit_card_amount", "aggregated"),
    }
