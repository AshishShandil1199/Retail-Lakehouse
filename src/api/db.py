"""DuckDB access layer for the gold table.

Spark owns the *write* side (heavy ETL -> Delta). DuckDB owns the *read* side:
it's an embedded, zero-server engine that queries the gold Delta table directly,
which is ideal for a low-latency API (and, later, a GenAI "ask your data" bot).

The gold source is auto-detected:
* a real Delta table (has ``_delta_log/``) is read with ``delta_scan`` (honours
  the transaction log, so reprocessed partitions are never double-counted);
* a plain Parquet directory (used by tests) is read with ``read_parquet``.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Optional

import duckdb

# Default gold table location: <project-root>/lakehouse/gold/fact_daily_revenue.
# The API only needs the gold path, so it stays independent of the pipeline code.
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_GOLD_PATH = _PROJECT_ROOT / "lakehouse" / "gold" / "fact_daily_revenue"

# Columns exposed by the gold table
GOLD_COLUMNS = [
    "order_date",
    "region",
    "category",
    "currency",
    "revenue_native",
    "revenue_usd",
    "order_count",
]


def get_gold_path() -> str:
    """Resolve the gold table location (env override wins, for tests/deploys)."""
    return os.environ.get("GOLD_PATH", _DEFAULT_GOLD_PATH.resolve().as_posix())


def _gold_relation(source: str) -> str:
    """Return a DuckDB table expression for the gold source."""
    path = Path(source)
    if (path / "_delta_log").exists():
        return f"delta_scan('{source}')"
    # Parquet directory (hive-partitioned by order_date) or single file
    if path.is_dir():
        return f"read_parquet('{source}/**/*.parquet', hive_partitioning = true)"
    return f"read_parquet('{source}')"


def _connect(source: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=":memory:")
    if (Path(source) / "_delta_log").exists():
        # Delta support ships as a DuckDB extension.
        con.execute("INSTALL delta; LOAD delta;")
    return con


def query_revenue(
    *,
    region: Optional[str] = None,
    category: Optional[str] = None,
    currency: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    source: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Return filtered gold rows (already at date/region/category/currency grain)."""
    source = source or get_gold_path()
    relation = _gold_relation(source)

    where: list[str] = []
    params: list[Any] = []
    if region:
        where.append("region = ?")
        params.append(region)
    if category:
        where.append("category = ?")
        params.append(category)
    if currency:
        where.append("currency = ?")
        params.append(currency.upper())
    if date_from:
        where.append("order_date >= ?")
        params.append(date_from)
    if date_to:
        where.append("order_date <= ?")
        params.append(date_to)

    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    sql = f"""
        SELECT
            CAST(order_date AS VARCHAR)      AS order_date,
            region,
            category,
            currency,
            revenue_native,
            revenue_usd,
            order_count
        FROM {relation}
        {where_sql}
        ORDER BY order_date, region, category, currency
    """

    con = _connect(source)
    try:
        cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        con.close()


def query_one(sql: str, params: Optional[list[Any]] = None,
              source: Optional[str] = None) -> Optional[tuple]:
    """Run a read-only query and return the first row as a tuple (or None).

    Used by the /ask stretch endpoint. The ``{gold}`` placeholder in ``sql`` is
    replaced with the resolved gold relation.
    """
    source = source or get_gold_path()
    con = _connect(source)
    try:
        resolved = sql.replace("{gold}", _gold_relation(source))
        return con.execute(resolved, params or []).fetchone()
    finally:
        con.close()


def gold_available(source: Optional[str] = None) -> bool:
    source = source or get_gold_path()
    path = Path(source)
    return (path / "_delta_log").exists() or (
        path.is_dir() and any(path.rglob("*.parquet"))
    )
