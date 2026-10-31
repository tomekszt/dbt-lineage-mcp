"""Load a dbt manifest (plus an optional catalog) and index it for lookups."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# dbt adapter type -> sqlglot dialect name.
ADAPTER_DIALECTS = {
    "bigquery": "bigquery",
    "snowflake": "snowflake",
    "postgres": "postgres",
    "redshift": "redshift",
    "duckdb": "duckdb",
    "databricks": "databricks",
    "spark": "spark",
    "trino": "trino",
    "athena": "trino",
    "sqlserver": "tsql",
    "fabric": "tsql",
    "clickhouse": "clickhouse",
}

# Resource types that are backed by a relation in the warehouse.
RELATION_TYPES = {"model", "snapshot", "seed", "source"}


def normalize_ident(value: str | None) -> str:
    """Lowercase an identifier and strip any quoting characters."""
    return (value or "").strip().strip('"`[]').lower()


@dataclass
class Node:
    unique_id: str
    resource_type: str
    name: str
    package_name: str = ""
    database: str | None = None
    schema: str | None = None
    identifier: str | None = None
    relation_name: str | None = None
    description: str = ""
    columns: dict[str, dict[str, Any]] = field(default_factory=dict)
    columns_from_catalog: bool = False
    materialized: str | None = None
    tags: list[str] = field(default_factory=list)
    path: str | None = None
    raw_code: str | None = None
    compiled_code: str | None = None
    source_name: str | None = None
    depends_on: list[str] = field(default_factory=list)
    # Exposure-only fields.
    exposure_type: str | None = None
    owner: str | None = None
    url: str | None = None

    @property
    def display_name(self) -> str:
        if self.resource_type == "source":
            return f"{self.source_name}.{self.name}"
        return self.name

    def brief(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "unique_id": self.unique_id,
            "name": self.display_name,
            "resource_type": self.resource_type,
        }
        if self.relation_name:
            out["relation"] = self.relation_name
        return out


def _node_from_manifest(raw: dict[str, Any]) -> Node:
    resource_type = raw.get("resource_type", "")
    columns = {
        normalize_ident(name): {
            "name": col.get("name", name),
            "description": col.get("description") or "",
            "data_type": col.get("data_type"),
        }
        for name, col in (raw.get("columns") or {}).items()
    }
    identifier = raw.get("identifier") if resource_type == "source" else raw.get("alias")
    return Node(
        unique_id=raw["unique_id"],
        resource_type=resource_type,
        name=raw.get("name", ""),
        package_name=raw.get("package_name", ""),
        database=raw.get("database"),
        schema=raw.get("schema"),
        identifier=identifier or raw.get("name"),
        relation_name=raw.get("relation_name"),
        description=raw.get("description") or "",
        columns=columns,
        materialized=(raw.get("config") or {}).get("materialized"),
        tags=list(raw.get("tags") or []),
        path=raw.get("original_file_path"),
        raw_code=raw.get("raw_code") or raw.get("raw_sql"),
        compiled_code=raw.get("compiled_code") or raw.get("compiled_sql"),
        source_name=raw.get("source_name"),
        depends_on=list((raw.get("depends_on") or {}).get("nodes") or []),
    )


def _exposure_from_manifest(raw: dict[str, Any]) -> Node:
    owner = raw.get("owner") or {}
    return Node(
        unique_id=raw["unique_id"],
        resource_type="exposure",
        name=raw.get("name", ""),
        package_name=raw.get("package_name", ""),
        description=raw.get("description") or "",
        tags=list(raw.get("tags") or []),
        path=raw.get("original_file_path"),
        depends_on=list((raw.get("depends_on") or {}).get("nodes") or []),
        exposure_type=raw.get("type"),
        owner=owner.get("name") or owner.get("email"),
        url=raw.get("url"),
    )


class Project:
    """An indexed view of one dbt project's manifest."""

    def __init__(self, manifest: dict[str, Any], catalog: dict[str, Any] | None = None):
        metadata = manifest.get("metadata") or {}
        self.adapter_type: str | None = metadata.get("adapter_type")
        self.dialect: str | None = ADAPTER_DIALECTS.get(self.adapter_type or "")
        self.generated_at: str | None = metadata.get("generated_at")
        self.has_catalog = catalog is not None

        self.nodes: dict[str, Node] = {}
        for raw in (manifest.get("nodes") or {}).values():
            if raw.get("resource_type") in RELATION_TYPES:
                node = _node_from_manifest(raw)
                self.nodes[node.unique_id] = node
        for raw in (manifest.get("sources") or {}).values():
            node = _node_from_manifest(raw)
            self.nodes[node.unique_id] = node
        for raw in (manifest.get("exposures") or {}).values():
            node = _exposure_from_manifest(raw)
            self.nodes[node.unique_id] = node

        if catalog:
            self._merge_catalog(catalog)

        self.parents: dict[str, list[str]] = defaultdict(list)
        self.children: dict[str, list[str]] = defaultdict(list)
        for node in self.nodes.values():
            for parent in node.depends_on:
                if parent in self.nodes:
                    self.parents[node.unique_id].append(parent)
                    self.children[parent].append(node.unique_id)

        self._relation_index: dict[str, set[str]] = defaultdict(set)
        for node in self.nodes.values():
            if node.resource_type in RELATION_TYPES:
                for key in self._relation_keys(node.database, node.schema, node.identifier):
                    self._relation_index[key].add(node.unique_id)

    # -- loading -------------------------------------------------------------

    @classmethod
    def load(cls, manifest_path: str | Path, catalog_path: str | Path | None = None) -> Project:
        manifest_path = Path(manifest_path)
        manifest = json.loads(manifest_path.read_text())
        if catalog_path is None:
            candidate = manifest_path.with_name("catalog.json")
            catalog_path = candidate if candidate.exists() else None
        catalog = json.loads(Path(catalog_path).read_text()) if catalog_path else None
        return cls(manifest, catalog)

    def _merge_catalog(self, catalog: dict[str, Any]) -> None:
        entries = {**(catalog.get("nodes") or {}), **(catalog.get("sources") or {})}
        for unique_id, entry in entries.items():
            node = self.nodes.get(unique_id)
            if node is None:
                continue
            cat_columns = sorted(
                (entry.get("columns") or {}).values(), key=lambda c: c.get("index", 0)
            )
            if not cat_columns:
                continue
            merged: dict[str, dict[str, Any]] = {}
            for col in cat_columns:
                key = normalize_ident(col["name"])
                documented = node.columns.get(key, {})
                merged[key] = {
                    "name": col["name"],
                    "description": documented.get("description", ""),
                    "data_type": col.get("type") or documented.get("data_type"),
                }
            node.columns = merged
            node.columns_from_catalog = True

    # -- lookups -------------------------------------------------------------

    @staticmethod
    def _relation_keys(database: str | None, schema: str | None, name: str | None) -> list[str]:
        parts = [normalize_ident(p) for p in (database, schema, name)]
        db, sch, nm = parts
        keys = []
        if db and sch and nm:
            keys.append(f"{db}.{sch}.{nm}")
        if sch and nm:
            keys.append(f"{sch}.{nm}")
        if nm:
            keys.append(nm)
        return keys

    def resolve_relation(
        self, database: str | None, schema: str | None, name: str | None
    ) -> str | None:
        """Map a physical relation (as written in SQL) to a node id, if unambiguous."""
        for key in self._relation_keys(database, schema, name):
            matches = self._relation_index.get(key)
            if matches and len(matches) == 1:
                return next(iter(matches))
            if matches:
                return None
        return None

    def get(self, ref: str) -> Node:
        """Find a node by unique_id, model name, `source.table`, or relation name."""
        ref = ref.strip()
        if ref in self.nodes:
            return self.nodes[ref]

        wanted = normalize_ident(ref)
        by_name = [
            n
            for n in self.nodes.values()
            if normalize_ident(n.display_name) == wanted or normalize_ident(n.name) == wanted
        ]
        # Prefer models over sources/seeds that share a name.
        by_name.sort(key=lambda n: n.resource_type != "model")
        if by_name and (len(by_name) == 1 or by_name[0].resource_type != by_name[1].resource_type):
            return by_name[0]

        parts = [normalize_ident(p) for p in re.split(r"\.", ref) if p]
        if 1 <= len(parts) <= 3:
            padded = [None] * (3 - len(parts)) + parts
            uid = self.resolve_relation(*padded)
            if uid:
                return self.nodes[uid]

        if len(by_name) > 1:
            options = ", ".join(n.unique_id for n in by_name)
            raise LookupError(f"'{ref}' is ambiguous; use one of: {options}")
        suggestions = [n.display_name for n in self.search(ref, limit=5)]
        hint = f" Did you mean: {', '.join(suggestions)}?" if suggestions else ""
        raise LookupError(f"No model, source or seed named '{ref}'.{hint}")

    # -- search --------------------------------------------------------------

    def search(
        self, query: str, resource_types: list[str] | None = None, limit: int = 10
    ) -> list[Node]:
        """Rank nodes by how well their name, description, columns and tags match the query."""
        tokens = [t for t in re.split(r"[\s_.\-]+", query.lower()) if t]
        if not tokens:
            return []
        wanted = query.strip().lower()
        scored: list[tuple[float, Node]] = []
        for node in self.nodes.values():
            if resource_types and node.resource_type not in resource_types:
                continue
            name = node.display_name.lower()
            description = node.description.lower()
            column_names = " ".join(node.columns)
            tags = " ".join(node.tags).lower()
            score = 0.0
            if name == wanted:
                score += 100
            elif wanted in name:
                score += 40
            for token in tokens:
                if token in name:
                    score += 10
                if token in description:
                    score += 3
                if token in column_names:
                    score += 2
                if token in tags:
                    score += 4
            if score:
                scored.append((score, node))
        scored.sort(key=lambda pair: (-pair[0], pair[1].display_name))
        return [node for _, node in scored[:limit]]

    def search_columns(self, column: str, exact: bool = False) -> list[tuple[Node, dict]]:
        wanted = normalize_ident(column)
        hits = []
        for node in self.nodes.values():
            for key, col in node.columns.items():
                if key == wanted or (not exact and wanted in key):
                    hits.append((node, col))
        hits.sort(key=lambda hit: (normalize_ident(hit[1]["name"]) != wanted, hit[0].display_name))
        return hits

    def summary(self) -> dict[str, Any]:
        counts: dict[str, int] = defaultdict(int)
        for node in self.nodes.values():
            counts[node.resource_type] += 1
        compiled = sum(
            1 for n in self.nodes.values() if n.resource_type == "model" and n.compiled_code
        )
        return {
            "adapter_type": self.adapter_type,
            "sql_dialect": self.dialect,
            "manifest_generated_at": self.generated_at,
            "catalog_loaded": self.has_catalog,
            "counts": dict(counts),
            "models_with_compiled_sql": compiled,
        }
