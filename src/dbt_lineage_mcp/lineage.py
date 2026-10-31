"""Table and column lineage across a whole dbt project."""

from __future__ import annotations

from collections import deque
from typing import Any

from .manifest import Node, Project, normalize_ident
from .sql_lineage import SourceColumn, SqlAnalysis, SqlAnalysisError, analyze, output_columns

# Every column lineage result carries this, so a client can tell facts from guesses.
TRUST_NOTE = (
    "Entries under 'edges' come from parsing each model's compiled SQL and are facts. "
    "Entries under 'untraced' could not be parsed or mapped; the hint fields in them "
    "(likely_source, assumed_column) are guesses that must be checked against the SQL "
    "before being reported as lineage."
)
SQL_EXCERPT_CHARS = 1500
TRANSFORMABLE_TYPES = ("model", "snapshot")


def _relation_text(parts: tuple) -> str:
    return ".".join(p for p in parts if p) or "<unknown>"


def table_lineage(
    project: Project, ref: str, direction: str = "both", max_depth: int | None = None
) -> dict[str, Any]:
    """Every node upstream and/or downstream of a node, with its distance."""
    root = project.get(ref)
    result: dict[str, Any] = {"node": root.brief()}

    def walk(graph: dict[str, list[str]]) -> list[dict[str, Any]]:
        seen = {root.unique_id: 0}
        queue = deque([root.unique_id])
        while queue:
            current = queue.popleft()
            if max_depth is not None and seen[current] >= max_depth:
                continue
            for neighbour in graph.get(current, []):
                if neighbour not in seen:
                    seen[neighbour] = seen[current] + 1
                    queue.append(neighbour)
        found = [
            {**project.nodes[uid].brief(), "distance": distance}
            for uid, distance in seen.items()
            if uid != root.unique_id
        ]
        return sorted(found, key=lambda n: (n["distance"], n["name"]))

    if direction in ("upstream", "both"):
        upstream = walk(project.parents)
        result["upstream"] = upstream
        result["upstream_sources"] = [n["name"] for n in upstream if n["resource_type"] == "source"]
    if direction in ("downstream", "both"):
        downstream = walk(project.children)
        result["downstream"] = downstream
        result["downstream_exposures"] = [
            n["name"] for n in downstream if n["resource_type"] == "exposure"
        ]
    return result


class LineageEngine:
    """Column lineage over a project, with per-model parse results cached."""

    def __init__(self, project: Project):
        self.project = project
        self._analyses: dict[str, SqlAnalysis | SqlAnalysisError] = {}
        self._columns: dict[str, list[str] | None] = {}
        self._resolving: set[str] = set()

    # -- schema --------------------------------------------------------------

    def known_columns(self, unique_id: str) -> list[str] | None:
        """Best known column list for a node, or None if it cannot be determined.

        Order of preference: catalog.json, the parsed output of the model's compiled
        SQL, then the columns documented in YAML.
        """
        if unique_id in self._columns:
            return self._columns[unique_id]
        if unique_id in self._resolving:  # defensive: dbt graphs are acyclic
            return None
        node = self.project.nodes[unique_id]
        columns: list[str] | None = None
        if node.columns_from_catalog:
            columns = list(node.columns)
        elif node.resource_type in TRANSFORMABLE_TYPES and node.compiled_code:
            self._resolving.add(unique_id)
            try:
                parsed = output_columns(
                    node.compiled_code, self.project.dialect, self.schema_for(unique_id)
                )
                if "*" not in parsed:
                    columns = [normalize_ident(c) for c in parsed]
            except SqlAnalysisError:
                pass
            finally:
                self._resolving.discard(unique_id)
        if columns is None and node.columns:
            columns = list(node.columns)
        self._columns[unique_id] = columns
        return columns

    def schema_for(self, unique_id: str) -> dict:
        """A sqlglot schema covering the relations a node reads."""
        entries: list[tuple[Node, list[str]]] = []
        for parent_id in self.project.parents.get(unique_id, []):
            parent = self.project.nodes[parent_id]
            if parent.resource_type == "exposure" or not parent.identifier:
                continue
            columns = self.known_columns(parent_id)
            if columns:
                entries.append((parent, columns))

        with_database = all(p.database for p, _ in entries)
        schema: dict = {}
        for parent, columns in entries:
            path = [parent.database, parent.schema] if with_database else [parent.schema]
            level = schema
            for part in path:
                level = level.setdefault(part or "", {})
            level[parent.identifier] = {c: "UNKNOWN" for c in columns}
        return schema

    def analysis(self, unique_id: str) -> SqlAnalysis:
        cached = self._analyses.get(unique_id)
        if cached is None:
            node = self.project.nodes[unique_id]
            if not node.compiled_code:
                cached = SqlAnalysisError(
                    "no compiled SQL in the manifest (run `dbt compile` to produce it)"
                )
            else:
                try:
                    cached = analyze(
                        node.compiled_code, self.project.dialect, self.schema_for(unique_id)
                    )
                except SqlAnalysisError as e:
                    cached = e
            self._analyses[unique_id] = cached
        if isinstance(cached, SqlAnalysisError):
            raise cached
        return cached

    # -- helpers -------------------------------------------------------------

    def _resolve(self, source: SourceColumn) -> Node | None:
        uid = self.project.resolve_relation(*source.table)
        return self.project.nodes.get(uid) if uid else None

    def _untraced(self, node: Node, column: str, reason: str, **extra: Any) -> dict[str, Any]:
        entry: dict[str, Any] = {"model": node.display_name, "column": column, "reason": reason}
        entry.update({k: v for k, v in extra.items() if v is not None})
        if node.compiled_code:
            entry["compiled_sql_excerpt"] = node.compiled_code[:SQL_EXCERPT_CHARS]
        return entry

    def _schema_gaps(self, unique_id: str) -> dict[str, str]:
        """Direct parents whose columns are unknown, with the reason for each."""
        gaps = {}
        for parent_id in self.project.parents.get(unique_id, []):
            parent = self.project.nodes[parent_id]
            if parent.resource_type == "exposure" or self.known_columns(parent_id) is not None:
                continue
            if parent.resource_type in TRANSFORMABLE_TYPES and not parent.compiled_code:
                gaps[parent.display_name] = "has no compiled SQL"
            else:
                gaps[parent.display_name] = "has no catalog.json entry or documented columns"
        return gaps

    def _unresolved_reason(self, node: Node, column: str) -> dict[str, Any]:
        gaps = self._schema_gaps(node.unique_id)
        if not gaps:
            return {"reason": f"column '{column}' could not be attributed to one table "
                              "(unqualified column with several tables in scope?)"}
        listed = "; ".join(f"{name} {why}" for name, why in gaps.items())
        return {
            "reason": f"column '{column}' could not be attributed to a table because the "
                      f"columns of an upstream relation are unknown: {listed}",
            "likely_source": next(iter(gaps)) if len(gaps) == 1 else None,
            "assumed_column": column if len(gaps) == 1 else None,
        }

    def _require_column(self, node: Node, column: str) -> None:
        columns = self.known_columns(node.unique_id)
        if columns is not None and column not in columns:
            raise ValueError(
                f"'{node.display_name}' has no column '{column}'. "
                f"Known columns: {', '.join(columns)}"
            )

    # -- upstream ------------------------------------------------------------

    def upstream(self, ref: str, column: str, max_depth: int = 10) -> dict[str, Any]:
        """Where a column's data comes from, hop by hop back to sources and seeds."""
        root = self.project.get(ref)
        column = normalize_ident(column)
        self._require_column(root, column)

        edges: list[dict[str, Any]] = []
        origins: list[dict[str, Any]] = []
        untraced: list[dict[str, Any]] = []
        constants: list[dict[str, Any]] = []
        truncated: list[dict[str, Any]] = []
        visited: set[tuple[str, str]] = set()
        queue = deque([(root.unique_id, column, 0)])

        while queue:
            uid, col, depth = queue.popleft()
            if (uid, col) in visited:
                continue
            visited.add((uid, col))
            node = self.project.nodes[uid]

            if node.resource_type not in TRANSFORMABLE_TYPES:
                origins.append({**node.brief(), "column": col})
                continue
            try:
                analysis = self.analysis(uid)
            except SqlAnalysisError as e:
                untraced.append(self._untraced(node, col, str(e)))
                continue
            sources = analysis.lineage.get(col)
            if sources is None:
                untraced.append(self._untraced(node, col, "column not found in the compiled SQL output"))
                continue
            if not sources:
                constants.append({"model": node.display_name, "column": col})
                continue

            for source in sources:
                target = self._resolve(source)
                relation = target.display_name if target else _relation_text(source.table)
                if source.kind == "star":
                    why = self._schema_gaps(node.unique_id).get(relation, "has unknown columns")
                    untraced.append(self._untraced(
                        node, col,
                        f"reads `*` from {relation}, which {why}; run `dbt compile` and "
                        "`dbt docs generate` (catalog.json) or document its columns",
                        likely_source=relation,
                        assumed_column=source.column,
                    ))
                    continue
                if source.kind == "unresolved":
                    detail = self._unresolved_reason(node, normalize_ident(source.column))
                    untraced.append(self._untraced(node, col, **detail))
                    continue

                source_col = normalize_ident(source.column)
                edges.append({
                    "model": node.display_name,
                    "column": col,
                    "source": relation,
                    "source_column": source_col,
                    "source_in_project": target is not None,
                    "transformation": source.transformation,
                    "expression": source.expression,
                })
                if target is None:
                    origins.append({"relation": relation, "column": source_col, "resource_type": "external"})
                elif depth + 1 >= max_depth:
                    truncated.append({"model": target.display_name, "column": source_col})
                else:
                    queue.append((target.unique_id, source_col, depth + 1))

        return {
            "model": root.display_name,
            "column": column,
            "edges": edges,
            "origins": origins,
            "constants": constants,
            "untraced": untraced,
            "truncated_at_max_depth": truncated,
            "note": TRUST_NOTE,
        }

    # -- downstream ----------------------------------------------------------

    def downstream(self, ref: str, column: str, max_depth: int = 10) -> dict[str, Any]:
        """Every model, column and exposure that consumes a column, and how."""
        root = self.project.get(ref)
        column = normalize_ident(column)
        self._require_column(root, column)

        edges: list[dict[str, Any]] = []
        references: list[dict[str, Any]] = []
        exposures: dict[str, dict[str, Any]] = {}
        untraced: list[dict[str, Any]] = []
        truncated: list[dict[str, Any]] = []
        visited: set[tuple[str, str]] = set()
        queue = deque([(root.unique_id, column, 0)])

        while queue:
            uid, col, depth = queue.popleft()
            if (uid, col) in visited:
                continue
            visited.add((uid, col))
            node = self.project.nodes[uid]

            for child_id in self.project.children.get(uid, []):
                child = self.project.nodes[child_id]
                if child.resource_type == "exposure":
                    exposures.setdefault(child.unique_id, {
                        "name": child.name,
                        "type": child.exposure_type,
                        "owner": child.owner,
                        "url": child.url,
                        "via": [],
                    })["via"].append(f"{node.display_name}.{col}")
                    continue
                if child.resource_type not in TRANSFORMABLE_TYPES:
                    continue
                try:
                    analysis = self.analysis(child_id)
                except SqlAnalysisError as e:
                    untraced.append(self._untraced(child, "*", str(e), reads_from=node.display_name))
                    continue

                for out_col, sources in analysis.lineage.items():
                    out_col = normalize_ident(out_col)
                    for source in sources:
                        if normalize_ident(source.column) != col:
                            continue
                        if source.kind == "unresolved":
                            untraced.append(self._untraced(
                                child, out_col,
                                f"uses an unqualified '{col}' that may come from {node.display_name}",
                            ))
                            continue
                        target = self._resolve(source)
                        if target is None or target.unique_id != uid:
                            continue
                        if source.kind == "star":
                            untraced.append(self._untraced(
                                child, out_col,
                                f"reads `*` from {node.display_name} and its column list is unknown",
                                likely_source=node.display_name,
                                assumed_column=col,
                            ))
                            continue
                        edges.append({
                            "model": node.display_name,
                            "column": col,
                            "consumer": child.display_name,
                            "consumer_column": out_col,
                            "transformation": source.transformation,
                            "expression": source.expression,
                        })
                        if depth + 1 >= max_depth:
                            truncated.append({"model": child.display_name, "column": out_col})
                        else:
                            queue.append((child_id, out_col, depth + 1))

                for ref_ in analysis.clause_references:
                    if normalize_ident(ref_.column) != col:
                        continue
                    target_id = self.project.resolve_relation(*ref_.table)
                    if target_id == uid:
                        references.append({
                            "model": node.display_name,
                            "column": col,
                            "consumer": child.display_name,
                            "used_in": ref_.clause,
                        })

        return {
            "model": root.display_name,
            "column": column,
            "edges": edges,
            "used_in_joins_filters_grouping": references,
            "exposures": list(exposures.values()),
            "untraced": untraced,
            "truncated_at_max_depth": truncated,
            "note": TRUST_NOTE,
        }
