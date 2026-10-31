import pytest

from dbt_lineage_mcp.tools import LineageTools, locate_manifest


def test_locate_manifest_from_project_dir(tmp_path, monkeypatch):
    monkeypatch.delenv("DBT_MANIFEST_PATH", raising=False)
    assert locate_manifest(project_dir=str(tmp_path)) == tmp_path / "target" / "manifest.json"


def test_missing_manifest_explains_what_to_run(tmp_path):
    tools = LineageTools(tmp_path / "nope.json")
    with pytest.raises(FileNotFoundError, match="dbt compile"):
        tools.project_summary()


def test_summary(manifest_file):
    summary = LineageTools(manifest_file).project_summary()
    assert summary["counts"] == {"model": 5, "source": 3, "exposure": 1}
    assert summary["models_with_compiled_sql"] == 5
    assert summary["catalog_loaded"] is False


def test_get_model_falls_back_to_parsed_columns(manifest_file):
    details = LineageTools(manifest_file).get_model("stg_payments")
    assert details["columns_origin"] == "parsed from compiled SQL"
    assert [c["name"] for c in details["columns"]] == ["payment_id", "order_id", "payment_method", "amount"]
    assert [p["name"] for p in details["parents"]] == ["stripe.raw_payments"]


def test_get_model_sql(manifest_file):
    tools = LineageTools(manifest_file)
    assert "sum(amount)" in tools.get_model_sql("orders")["sql"]
    assert tools.get_model_sql("orders", compiled=False)["sql"].startswith("-- raw jinja")


def test_invalid_direction(manifest_file):
    with pytest.raises(ValueError, match="direction"):
        LineageTools(manifest_file).get_table_lineage("orders", direction="sideways")
