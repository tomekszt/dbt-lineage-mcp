"""Column-level lineage for one compiled SQL statement, built on sqlglot.

This module knows nothing about dbt: it takes SQL plus a schema of the tables the
SQL reads, and reports which physical table columns feed each output column.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.lineage import Node, lineage, to_node
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope, traverse_scope
from sqlglot.schema import ensure_schema

TableParts = tuple  # (catalog, db, name), each str | None

_CLAUSES = (
    (exp.Join, "join"),
    (exp.Where, "filter"),
    (exp.Having, "filter"),
    (exp.Qualify, "filter"),
    (exp.Group, "group_by"),
)
_MAX_PATH = 200


class SqlAnalysisError(Exception):
    """Raised when a statement cannot be parsed or qualified."""


@dataclass(frozen=True)
class SourceColumn:
    """One physical column that an output column is derived from."""

    # "column": a known table column; "star": the table is read through an
    # unexpanded `*` (column then holds the name it is assumed to have, unverified);
    # "unresolved": a column sqlglot could not attribute to a table.
    kind: str
    table: TableParts
    column: str | None
    transformation: str  # pass_through | renamed | transformed | aggregated
    expression: str | None = None


@dataclass(frozen=True)
class ClauseReference:
    """A table column used in a join, filter or group-by rather than projected."""

    table: TableParts
    column: str
    clause: str


@dataclass
class SqlAnalysis:
    output_columns: list[str]
    # Output column -> the columns it comes from. An empty list means the column
    # has no column inputs at all (a literal, current_timestamp(), ...).
    lineage: dict[str, list[SourceColumn]]
    clause_references: list[ClauseReference]


def table_parts(table: exp.Table) -> TableParts:
    return (table.catalog or None, table.db or None, table.name or None)


def _qualify(sql: str, dialect: str | None, schema: Any):
    try:
        expression = sqlglot.parse_one(sql, dialect=dialect)
    except sqlglot.errors.SqlglotError as e:
        raise SqlAnalysisError(f"SQL could not be parsed: {e}") from e
    if not isinstance(expression, exp.Query):
        raise SqlAnalysisError("SQL is not a SELECT query")
    try:
        expression = qualify(
            expression,
            dialect=dialect,
            schema=schema,
            validate_qualify_columns=False,
            identify=False,
        )
    except Exception as e:  # sqlglot raises a wide range of errors here
        raise SqlAnalysisError(f"SQL could not be qualified: {e}") from e
    return expression


def output_columns(sql: str, dialect: str | None, schema: dict | None = None) -> list[str]:
    """Names of the columns a query returns. Contains "*" if a star could not be expanded."""
    expression = _qualify(sql, dialect, ensure_schema(schema or {}, dialect=dialect))
    return list(expression.named_selects)


def analyze(sql: str, dialect: str | None, schema: dict | None = None) -> SqlAnalysis:
    """Trace every output column of a query back to the table columns it reads."""
    schema_obj = ensure_schema(schema or {}, dialect=dialect)
    expression = _qualify(sql, dialect, schema_obj)
    try:
        roots = lineage(
            None, expression, schema=schema_obj, dialect=dialect, scope=build_scope(expression)
        )
    except Exception as e:
        raise SqlAnalysisError(f"Column lineage could not be built: {e}") from e

    traced = {name: _source_columns(node, name, dialect) for name, node in roots.items()}
    return SqlAnalysis(
        output_columns=list(roots),
        lineage=traced,
        clause_references=_clause_references(expression, schema_obj, dialect),
    )


def _last_part(name: str) -> str:
    return name.rsplit(".", 1)[-1].strip('"`')


def _source_columns(root: Node, output_name: str, dialect: str | None) -> list[SourceColumn]:
    found: dict[tuple, SourceColumn] = {}
    stack: list[tuple[Node, tuple, str]] = [(root, (), output_name)]
    while stack:
        node, path, parent_name = stack.pop()
        if node.downstream and len(path) < _MAX_PATH:
            for child in node.downstream:
                stack.append((child, path + (node.expression,), node.name))
            continue

        expression = node.expression
        if isinstance(expression, exp.Table):
            parts = table_parts(expression)
            if node.name.endswith("*"):
                kind, column = "star", _last_part(parent_name)
            else:
                kind, column = "column", _last_part(node.name)
        elif isinstance(expression, exp.Placeholder):
            parts, column, kind = (None, None, None), _last_part(node.name), "unresolved"
        else:
            continue  # a projection with no column inputs

        transformation, detail = _classify(path, output_name, column, dialect)
        key = (kind, parts, column)
        previous = found.get(key)
        if previous is None or _rank(transformation) > _rank(previous.transformation):
            found[key] = SourceColumn(kind, parts, column, transformation, detail)
    return list(found.values())


def _rank(transformation: str) -> int:
    return ("pass_through", "renamed", "transformed", "aggregated").index(transformation)


def _classify(path: tuple, output_name: str, leaf_column: str | None, dialect: str | None):
    """Describe how a value changes on its way from the leaf to the output column."""
    kind = "pass_through"
    detail = None
    for expression in path:
        inner = expression.unalias() if isinstance(expression, exp.Alias) else expression
        if isinstance(inner, (exp.Column, exp.Star, exp.Query)):
            continue
        if inner.find(exp.AggFunc) and not inner.find(exp.Window):
            kind = "aggregated"
        elif kind != "aggregated":
            kind = "transformed"
        if detail is None:
            detail = inner.sql(dialect=dialect)[:200]
    if kind == "pass_through" and leaf_column and leaf_column.lower() != output_name.lower():
        kind = "renamed"
    return kind, detail


def _enclosing_clause(column: exp.Column, stop: exp.Expression) -> str | None:
    node = column.parent
    while node is not None and node is not stop:
        for clause_type, label in _CLAUSES:
            if isinstance(node, clause_type):
                return label
        node = node.parent
    return None


def _clause_references(expression, schema, dialect) -> list[ClauseReference]:
    refs: set[ClauseReference] = set()
    for scope in traverse_scope(expression):
        for column in scope.columns:
            clause = _enclosing_clause(column, scope.expression)
            if clause is None:
                continue
            source = scope.sources.get(column.table)
            if isinstance(source, exp.Table):
                refs.add(ClauseReference(table_parts(source), column.name, clause))
            elif isinstance(source, Scope):
                # The column comes from a CTE or subquery: follow it to the tables behind it.
                try:
                    node = to_node(column.name, scope=source, dialect=dialect, schema=schema)
                except Exception:
                    continue
                for src in _source_columns(node, column.name, dialect):
                    if src.kind == "column":
                        refs.add(ClauseReference(src.table, src.column, clause))
    return sorted(refs, key=lambda r: (str(r.table), r.column, r.clause))
