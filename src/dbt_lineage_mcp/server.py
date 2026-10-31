"""MCP server entry point (stdio transport)."""

from __future__ import annotations

import argparse
import functools
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from .tools import LineageTools, locate_manifest

INSTRUCTIONS = """\
Answers questions about a dbt project from its manifest: finding models, reading their SQL,
and tracing lineage at table and column level.

- "Which model has X" / "where is column Y": search_models, search_columns.
- "What feeds this table" / "what breaks if I change it": get_table_lineage.
- "Where does this column come from": get_column_lineage (upstream).
- "What uses this column": get_downstream_column_lineage.

Column lineage results separate facts from guesses. Report entries under `edges` as lineage.
Entries under `untraced` are hops the parser could not follow; you may read their
`compiled_sql_excerpt` (or get_model_sql) to continue by hand, but label that part as
"traced by reading SQL, unverified" and never merge it silently with `edges`.
"""


# Every tool only reads dbt artifacts, so clients may call them without confirmation.
READ_ONLY = ToolAnnotations(read_only_hint=True, open_world_hint=False)

# Mistakes the model can correct (unknown model, missing column, no manifest) go back to it
# as readable errors; anything else stays an opaque crash that is only logged.
ANTICIPATED_ERRORS = (LookupError, ValueError, FileNotFoundError)


def _tool_errors(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except ANTICIPATED_ERRORS as e:
            raise ToolError(str(e)) from e

    return wrapper


def build_server(tools: LineageTools) -> MCPServer:
    server = MCPServer("dbt-lineage", instructions=INSTRUCTIONS)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def project_summary() -> dict[str, Any]:
        """Counts of models, sources, seeds and exposures, the SQL dialect, and whether a
        catalog is loaded. Call this first if lineage results look incomplete."""
        return tools.project_summary()

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def search_models(query: str, resource_type: str | None = None, limit: int = 10) -> list[dict[str, Any]]:
        """Find models, sources, seeds or snapshots by keywords matched against names,
        descriptions, column names and tags. resource_type optionally narrows the search
        to one of: model, source, seed, snapshot, exposure."""
        return tools.search_models(query, resource_type=resource_type, limit=limit)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def search_columns(column: str, exact: bool = False, limit: int = 50) -> list[dict[str, Any]]:
        """List every model and source that has a column with this name (substring match
        unless exact=true)."""
        return tools.search_columns(column, exact=exact, limit=limit)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def get_model(name: str) -> dict[str, Any]:
        """Details of one node: description, materialization, file path, columns, and its
        direct parents and children. name may be a model name, `source_name.table`, a
        unique_id, or a relation name."""
        return tools.get_model(name)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def get_model_sql(name: str, compiled: bool = True) -> dict[str, Any]:
        """The model's compiled SQL (default) or its raw Jinja SQL."""
        return tools.get_model_sql(name, compiled=compiled)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def get_table_lineage(name: str, direction: str = "both", max_depth: int | None = None) -> dict[str, Any]:
        """All nodes upstream and/or downstream of a node, with distance in hops.
        direction: upstream | downstream | both. Leave max_depth empty for the full graph;
        upstream_sources and downstream_exposures summarise the ends of the graph."""
        return tools.get_table_lineage(name, direction=direction, max_depth=max_depth)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def get_column_lineage(name: str, column: str, max_depth: int = 10) -> dict[str, Any]:
        """Where a column's data comes from: each hop back to sources and seeds, parsed from
        compiled SQL, with how the value changes on the way (pass_through, renamed,
        transformed, aggregated). Hops under `untraced` are not verified."""
        return tools.get_column_lineage(name, column, max_depth=max_depth)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def get_downstream_column_lineage(name: str, column: str, max_depth: int = 10) -> dict[str, Any]:
        """Everything that consumes a column: downstream model columns derived from it, models
        that use it in joins, filters or GROUP BY, and exposures at the end of those paths.
        Use it for "what breaks if I change or drop this column"."""
        return tools.get_downstream_column_lineage(name, column, max_depth=max_depth)

    @server.tool(annotations=READ_ONLY)
    @_tool_errors
    def reload_manifest() -> dict[str, Any]:
        """Re-read manifest.json (and catalog.json) after running dbt again."""
        return tools.reload()

    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="MCP server for dbt lineage.")
    parser.add_argument("--manifest", help="Path to manifest.json (default: $DBT_MANIFEST_PATH)")
    parser.add_argument("--project-dir", help="dbt project directory; reads target/manifest.json")
    parser.add_argument("--catalog", help="Path to catalog.json (default: next to manifest.json)")
    args = parser.parse_args()

    tools = LineageTools(locate_manifest(args.manifest, args.project_dir), args.catalog)
    build_server(tools).run()


if __name__ == "__main__":
    main()
