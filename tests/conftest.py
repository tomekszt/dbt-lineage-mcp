"""A small jaffle-shop style manifest with compiled SQL, built in code."""

from __future__ import annotations

import copy
import json

import pytest

from dbt_lineage_mcp.manifest import Project

DB, SCHEMA = "jaffle", "main"


def rel(name: str, schema: str = SCHEMA) -> str:
    return f'"{DB}"."{schema}"."{name}"'


def source(source_name: str, name: str, columns: list[str] | None = None, description: str = "") -> dict:
    return {
        "unique_id": f"source.jaffle.{source_name}.{name}",
        "resource_type": "source",
        "name": name,
        "source_name": source_name,
        "package_name": "jaffle",
        "database": DB,
        "schema": "raw",
        "identifier": name,
        "relation_name": rel(name, "raw"),
        "description": description,
        "columns": {c: {"name": c, "description": ""} for c in columns or []},
    }


def model(name: str, sql: str, depends_on: list[str], columns: dict | None = None,
          description: str = "", materialized: str = "view", tags: list[str] | None = None) -> dict:
    return {
        "unique_id": f"model.jaffle.{name}",
        "resource_type": "model",
        "name": name,
        "package_name": "jaffle",
        "database": DB,
        "schema": SCHEMA,
        "alias": name,
        "relation_name": rel(name),
        "description": description,
        "columns": {c: {"name": c, "description": d} for c, d in (columns or {}).items()},
        "config": {"materialized": materialized},
        "tags": tags or [],
        "original_file_path": f"models/{name}.sql",
        "raw_code": f"-- raw jinja for {name}",
        "compiled_code": sql,
        "depends_on": {"nodes": depends_on},
    }


RAW_CUSTOMERS = "source.jaffle.jaffle_shop.raw_customers"
RAW_ORDERS = "source.jaffle.jaffle_shop.raw_orders"
RAW_PAYMENTS = "source.jaffle.stripe.raw_payments"

STG_CUSTOMERS = f"""
with source as (
    select * from {rel('raw_customers', 'raw')}
),
renamed as (
    select id as customer_id, first_name, last_name from source
)
select * from renamed
"""

# raw_orders has no documented columns, so `select *` from it cannot be expanded.
STG_ORDERS = f"""
with source as (
    select * from {rel('raw_orders', 'raw')}
)
select
    id as order_id,
    user_id as customer_id,
    order_date,
    status
from source
"""

STG_PAYMENTS = f"""
select
    id as payment_id,
    orderid as order_id,
    paymentmethod as payment_method,
    amount / 100 as amount
from {rel('raw_payments', 'raw')}
"""

CUSTOMERS = f"""
with customers as (
    select * from {rel('stg_customers')}
),
orders as (
    select * from {rel('stg_orders')}
),
payments as (
    select * from {rel('stg_payments')}
),
customer_orders as (
    select
        customer_id,
        min(order_date) as first_order,
        max(order_date) as most_recent_order,
        count(order_id) as number_of_orders
    from orders
    group by customer_id
),
customer_payments as (
    select orders.customer_id, sum(payments.amount) as total_amount
    from payments
    left join orders on payments.order_id = orders.order_id
    group by orders.customer_id
)
select
    customers.customer_id,
    customers.first_name,
    customers.last_name,
    customer_orders.first_order,
    customer_orders.most_recent_order,
    customer_orders.number_of_orders,
    customer_payments.total_amount as customer_lifetime_value,
    current_timestamp as loaded_at
from customers
left join customer_orders on customers.customer_id = customer_orders.customer_id
left join customer_payments on customers.customer_id = customer_payments.customer_id
"""

ORDERS = f"""
with orders as (
    select * from {rel('stg_orders')}
),
payments as (
    select * from {rel('stg_payments')}
),
order_payments as (
    select
        order_id,
        sum(case when payment_method = 'credit_card' then amount else 0 end) as credit_card_amount,
        sum(amount) as total_amount
    from payments
    where amount > 0
    group by order_id
)
select
    orders.order_id,
    orders.customer_id,
    orders.order_date,
    orders.status,
    order_payments.credit_card_amount,
    order_payments.total_amount as amount
from orders
left join order_payments on orders.order_id = order_payments.order_id
"""


def build_manifest() -> dict:
    nodes = [
        model("stg_customers", STG_CUSTOMERS, [RAW_CUSTOMERS], tags=["staging"]),
        model("stg_orders", STG_ORDERS, [RAW_ORDERS], tags=["staging"]),
        model("stg_payments", STG_PAYMENTS, [RAW_PAYMENTS], tags=["staging"]),
        model(
            "customers", CUSTOMERS,
            ["model.jaffle.stg_customers", "model.jaffle.stg_orders", "model.jaffle.stg_payments"],
            columns={"customer_id": "Primary key", "customer_lifetime_value": "Total paid"},
            description="One row per customer with order history and lifetime value.",
            materialized="table",
        ),
        model(
            "orders", ORDERS, ["model.jaffle.stg_orders", "model.jaffle.stg_payments"],
            columns={"order_id": "Primary key", "amount": "Total order amount"},
            description="One row per order with payment totals.",
            materialized="table",
        ),
    ]
    sources = [
        source("jaffle_shop", "raw_customers", ["id", "first_name", "last_name"]),
        source("jaffle_shop", "raw_orders"),
        source("stripe", "raw_payments", ["id", "orderid", "paymentmethod", "amount"],
               description="Payments exported from Stripe."),
    ]
    exposure = {
        "unique_id": "exposure.jaffle.weekly_dashboard",
        "resource_type": "exposure",
        "name": "weekly_dashboard",
        "type": "dashboard",
        "owner": {"name": "Analytics", "email": "analytics@example.com"},
        "url": "https://bi.example.com/dashboards/1",
        "depends_on": {"nodes": ["model.jaffle.customers", "model.jaffle.orders"]},
    }
    return {
        "metadata": {"adapter_type": "duckdb", "generated_at": "2026-10-31T00:00:00Z"},
        "nodes": {n["unique_id"]: n for n in nodes},
        "sources": {s["unique_id"]: s for s in sources},
        "exposures": {exposure["unique_id"]: exposure},
    }


def build_catalog() -> dict:
    """A catalog that only knows raw_orders, enough to make it traceable."""
    columns = ["id", "user_id", "order_date", "status"]
    return {
        "nodes": {},
        "sources": {
            RAW_ORDERS: {
                "columns": {
                    c: {"name": c, "type": "VARCHAR", "index": i} for i, c in enumerate(columns, 1)
                }
            }
        },
    }


@pytest.fixture
def manifest() -> dict:
    return copy.deepcopy(build_manifest())


@pytest.fixture
def project(manifest) -> Project:
    return Project(manifest)


@pytest.fixture
def project_with_catalog(manifest) -> Project:
    return Project(manifest, build_catalog())


@pytest.fixture
def manifest_file(tmp_path, manifest):
    path = tmp_path / "target" / "manifest.json"
    path.parent.mkdir()
    path.write_text(json.dumps(manifest))
    return path
