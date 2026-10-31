"""The tool surface, independent of the MCP transport so it can be tested directly."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from .lineage import LineageEngine, table_lineage
from .manifest import Project


def locate_manifest(manifest: str | None = None, project_dir: str | None = None) -> Path:
    """Find manifest.json from an explicit path, a dbt project dir, or the environment."""
    manifest = manifest or os.environ.get("DBT_MANIFEST_PATH")
    if manifest:
        return Path(manifest).expanduser()
    project_dir = project_dir or os.environ.get("DBT_PROJECT_DIR") or "."
    return Path(project_dir).expanduser() / "target" / "manifest.json"


class LineageTools:
    def __init__(self, manifest_path: str | Path, catalog_path: str | Path | None = None):
        self.manifest_path = Path(manifest_path)
        self.catalog_path = Path(catalog_path) if catalog_path else None
        self._project: Project | None = None
        self._engine: LineageEngine | None = None

    @property
    def project(self) -> Project:
        if self._project is None:
            self.reload()
        return self._project  # type: ignore[return-value]

    @property
    def engine(self) -> LineageEngine:
        if self._engine is None:
            self._engine = LineageEngine(self.project)
        return self._engine

    def reload(self) -> dict[str, Any]:
        if not self.manifest_path.exists():
            raise FileNotFoundError(
                f"No manifest at {self.manifest_path}. Run `dbt compile` (or `dbt docs generate`) "
                "in the project, or point DBT_MANIFEST_PATH at an existing manifest.json."
            )
        self._project = Project.load(self.manifest_path, self.catalog_path)
        self._engine = None
        return self.project_summary()

    # -- tools ---------------------------------------------------------------

    def project_summary(self) -> dict[str, Any]:
        return {"manifest_path": str(self.manifest_path), **self.project.summary()}

    def search_models(
        self, query: str, resource_type: str | None = None, limit: int = 10
    ) -> list[dict[str, Any]]:
        types = [resource_type] if resource_type else None
        return [
            {
                **node.brief(),
                "description": node.description[:300],
                "materialized": node.materialized,
                "tags": node.tags,
            }
            for node in self.project.search(query, resource_types=types, limit=limit)
        ]

    def search_columns(self, column: str, exact: bool = False, limit: int = 50) -> list[dict[str, Any]]:
        return [
            {
                **node.brief(),
                "column": col["name"],
                "data_type": col.get("data_type"),
                "description": (col.get("description") or "")[:200],
            }
            for node, col in self.project.search_columns(column, exact=exact)[:limit]
        ]

    def get_model(self, name: str) -> dict[str, Any]:
        node = self.project.get(name)
        columns = list(node.columns.values())
        columns_origin = "catalog" if node.columns_from_catalog else "documented"
        if not columns and node.resource_type in ("model", "snapshot"):
            parsed = self.engine.known_columns(node.unique_id) or []
            columns = [{"name": c} for c in parsed]
            columns_origin = "parsed from compiled SQL"
        return {
            **node.brief(),
            "description": node.description,
            "materialized": node.materialized,
            "tags": node.tags,
            "path": node.path,
            "columns": columns,
            "columns_origin": columns_origin,
            "parents": [self.project.nodes[p].brief() for p in self.project.parents.get(node.unique_id, [])],
            "children": [self.project.nodes[c].brief() for c in self.project.children.get(node.unique_id, [])],
            "has_compiled_sql": bool(node.compiled_code),
        }

    def get_model_sql(self, name: str, compiled: bool = True) -> dict[str, Any]:
        node = self.project.get(name)
        sql = node.compiled_code if compiled else node.raw_code
        if compiled and not sql:
            raise ValueError(f"'{node.display_name}' has no compiled SQL; run `dbt compile` first.")
        return {**node.brief(), "compiled": compiled, "sql": sql or ""}

    def get_table_lineage(
        self, name: str, direction: str = "both", max_depth: int | None = None
    ) -> dict[str, Any]:
        if direction not in ("upstream", "downstream", "both"):
            raise ValueError("direction must be 'upstream', 'downstream' or 'both'")
        return table_lineage(self.project, name, direction=direction, max_depth=max_depth)

    def get_column_lineage(self, name: str, column: str, max_depth: int = 10) -> dict[str, Any]:
        return self.engine.upstream(name, column, max_depth=max_depth)

    def get_downstream_column_lineage(
        self, name: str, column: str, max_depth: int = 10
    ) -> dict[str, Any]:
        return self.engine.downstream(name, column, max_depth=max_depth)
