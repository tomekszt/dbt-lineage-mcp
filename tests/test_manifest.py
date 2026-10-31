import pytest

from dbt_lineage_mcp.manifest import Project


def test_get_by_name_source_and_relation(project):
    assert project.get("customers").unique_id == "model.jaffle.customers"
    assert project.get("stripe.raw_payments").resource_type == "source"
    assert project.get('"jaffle"."main"."orders"').name == "orders"
    assert project.get("main.stg_orders").name == "stg_orders"


def test_get_unknown_suggests_similar(project):
    with pytest.raises(LookupError, match="Did you mean: .*customers"):
        project.get("customer")


def test_dialect_from_adapter(project):
    assert project.dialect == "duckdb"


def test_search_ranks_name_matches_first(project):
    results = [n.name for n in project.search("customers")]
    assert results[0] == "customers"
    assert "stg_customers" in results


def test_search_matches_descriptions_and_filters_type(project):
    results = project.search("stripe", resource_types=["source"])
    assert [n.display_name for n in results] == ["stripe.raw_payments"]


def test_search_columns(project):
    hits = project.search_columns("customer_lifetime_value", exact=True)
    assert [node.name for node, _ in hits] == ["customers"]


def test_parent_and_child_maps(project):
    assert set(project.parents["model.jaffle.orders"]) == {
        "model.jaffle.stg_orders",
        "model.jaffle.stg_payments",
    }
    assert "exposure.jaffle.weekly_dashboard" in project.children["model.jaffle.customers"]


def test_catalog_columns_replace_documented(manifest):
    from conftest import build_catalog

    project = Project(manifest, build_catalog())
    raw_orders = project.get("jaffle_shop.raw_orders")
    assert raw_orders.columns_from_catalog
    assert list(raw_orders.columns) == ["id", "user_id", "order_date", "status"]


def test_ambiguous_relation_is_not_resolved(manifest):
    clone = dict(manifest["nodes"]["model.jaffle.orders"], unique_id="model.other.orders", schema="other")
    manifest["nodes"]["model.other.orders"] = clone
    project = Project(manifest)
    assert project.resolve_relation(None, None, "orders") is None
    assert project.resolve_relation("jaffle", "other", "orders") == "model.other.orders"
