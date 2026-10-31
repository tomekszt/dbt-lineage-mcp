# dbt-lineage-mcp

An [MCP](https://modelcontextprotocol.io) server that lets an AI assistant answer questions
about any dbt project: *which model has this data, what feeds this table, where does this
column come from, and what breaks if I change it.*

It reads dbt's own artifacts (`target/manifest.json`, optionally `catalog.json`). It needs no
warehouse connection, and column lineage comes from parsing each model's compiled SQL with
[sqlglot](https://github.com/tobymao/sqlglot).

## What it answers

| Tool | Question |
|---|---|
| `search_models` | Which model, source or seed is about *orders*? (ranked by name, description, columns, tags) |
| `search_columns` | Which tables have a `customer_id` column? |
| `get_model` | What is this model: description, materialization, columns, direct parents and children |
| `get_model_sql` | Show me the compiled (or raw Jinja) SQL |
| `get_table_lineage` | What is upstream / downstream of this table, and at what distance? Which sources feed it, which exposures depend on it? |
| `get_column_lineage` | Where does `customers.lifetime_value` come from, hop by hop back to the source, and how is it transformed on the way? |
| `get_downstream_column_lineage` | What uses `stg_payments.amount`: derived columns, joins, filters, GROUP BYs, and the exposures at the end? |
| `project_summary`, `reload_manifest` | Health check, and re-reading artifacts after `dbt compile` |

Example, `get_column_lineage("customers", "customer_lifetime_value")`:

```json
{
  "edges": [
    {"model": "customers", "column": "customer_lifetime_value", "source": "stg_payments",
     "source_column": "amount", "transformation": "aggregated", "expression": "SUM(payments.amount)"},
    {"model": "stg_payments", "column": "amount", "source": "stripe.raw_payments",
     "source_column": "amount", "transformation": "transformed", "expression": "raw_payments.amount / 100"}
  ],
  "origins": [{"name": "stripe.raw_payments", "resource_type": "source", "column": "amount"}],
  "untraced": []
}
```

## Facts vs. guesses

Column lineage on real projects never parses 100% cleanly: there are unexpandable
`select *`, models that were never compiled, macros that emit unusual SQL. Instead of
guessing quietly, every result splits into:

- **`edges`**: hops proven by parsing the compiled SQL. These are facts.
- **`untraced`**: hops that could not be followed, each with a concrete `reason`, an
  unverified `likely_source` / `assumed_column` hint, and a `compiled_sql_excerpt`.

The server's MCP instructions tell the assistant to report `edges` as lineage. If it continues
an `untraced` hop by reading SQL, it must label that part as unverified. That makes the answers
safe to act on, e.g. before dropping a column.

## How column lineage works

1. For each model the server builds a sqlglot schema of the relations it reads. Each parent's
   columns come from, in order of preference, `catalog.json`, the parent's own parsed compiled
   SQL (so `select *` chains expand without a catalog), or columns documented in YAML.
2. The compiled SQL is qualified (every column bound to its table, stars expanded) and
   traced through CTEs, subqueries and set operations to physical table columns.
3. Each step is classified as `pass_through`, `renamed`, `transformed` or `aggregated`.
4. Physical relations are mapped back to dbt nodes (`db.schema.table`, `schema.table`, or
   `table` when unambiguous), and the walk continues model by model.
5. Downstream lineage runs the same analysis on each child. It also reports columns used only
   in `JOIN ... ON`, `WHERE`/`HAVING`/`QUALIFY` and `GROUP BY`. A change there can break a
   model even when the column is never selected.

The SQL dialect comes from the manifest's `adapter_type` (BigQuery, Snowflake, Postgres,
Redshift, DuckDB, Databricks, Spark, Trino, SQL Server, ...).

## Setup

```bash
pip install -e .            # or: uv pip install -e .
dbt compile                 # in your dbt project; `dbt docs generate` also writes catalog.json
```

Claude Code:

```bash
claude mcp add dbt-lineage -- dbt-lineage-mcp --project-dir /path/to/your/dbt/project
```

Claude Desktop or any other MCP client (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "dbt-lineage": {
      "command": "dbt-lineage-mcp",
      "args": ["--project-dir", "/path/to/your/dbt/project"]
    }
  }
}
```

Options: `--manifest PATH` (or `DBT_MANIFEST_PATH`), `--project-dir DIR` (or `DBT_PROJECT_DIR`;
reads `DIR/target/manifest.json`), and `--catalog PATH`, which defaults to `catalog.json` next
to the manifest.

## Limitations

- Lineage is only as good as the compiled SQL: run `dbt compile` (or `build`) first. A
  manifest from `dbt parse` alone has no compiled SQL.
- Sources read with `select *` need `catalog.json` or documented columns to be traced past.
- Ephemeral models are inlined by dbt as CTEs, so lineage passes through them without
  listing them as a hop.
- Join/filter usage is found for columns read directly or through CTEs and subqueries. Usage
  inside Jinja-generated dynamic SQL that does not compile to plain SQL is not seen.

## Development

```bash
pip install -e '.[dev]'
pytest
```

The tests use a small jaffle-shop-style manifest built in `tests/conftest.py`, plus a
BigQuery case covering backtick quoting, `SELECT * EXCEPT` and `GROUP BY 1`.

```
src/dbt_lineage_mcp/
  manifest.py     load and index manifest/catalog, search, relation resolution
  sql_lineage.py  dbt-agnostic column lineage for one SQL statement (sqlglot)
  lineage.py      table lineage, cross-model column lineage up and downstream
  tools.py        tool implementations (transport-independent, unit-tested)
  server.py       MCP server (MCPServer from the mcp 2.x SDK, stdio)
```
