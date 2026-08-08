"""Automated API tests.

These build a tiny **Parquet** gold fixture with DuckDB (no Spark/Java needed),
point the API at it via the ``GOLD_PATH`` env var, and exercise the endpoints
through FastAPI's TestClient. This keeps the test suite fast and hermetic.
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="session", autouse=True)
def gold_fixture(tmp_path_factory) -> Path:
    """Create a small Parquet gold table and expose it to the API."""
    gold_dir = tmp_path_factory.mktemp("gold")
    parquet_path = (gold_dir / "part-000.parquet").as_posix()

    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE gold AS
        SELECT * FROM (VALUES
            (DATE '2026-01-05', 'Europe',        'Electronics', 'USD', 100.0, 100.0, 1),
            (DATE '2026-01-05', 'Europe',        'Apparel',     'EUR', 100.0, 108.0, 1),
            (DATE '2026-01-06', 'APAC',          'Books',       'USD',  50.0,  50.0, 1),
            (DATE '2026-01-06', 'North America', 'Electronics', 'USD', 200.0, 200.0, 2)
        ) AS t(order_date, region, category, currency,
               revenue_native, revenue_usd, order_count)
        """
    )
    con.execute(f"COPY gold TO '{parquet_path}' (FORMAT PARQUET)")
    con.close()

    os.environ["GOLD_PATH"] = gold_dir.as_posix()
    return gold_dir


@pytest.fixture()
def client(gold_fixture) -> TestClient:
    from src.api.main import app

    return TestClient(app)


def test_health_ok(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["gold_available"] is True


def test_revenue_no_filters(client: TestClient) -> None:
    resp = client.get("/revenue")
    assert resp.status_code == 200
    body = resp.json()
    assert body["row_count"] == 4
    assert body["total_revenue_usd"] == pytest.approx(458.0)


def test_revenue_filter_region(client: TestClient) -> None:
    resp = client.get("/revenue", params={"region": "Europe"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["row_count"] == 2
    assert body["total_revenue_usd"] == pytest.approx(208.0)


def test_revenue_filter_category_and_date(client: TestClient) -> None:
    resp = client.get(
        "/revenue", params={"category": "Electronics", "date_from": "2026-01-06"}
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["row_count"] == 1
    assert body["results"][0]["region"] == "North America"


def test_revenue_bad_date_returns_400(client: TestClient) -> None:
    resp = client.get("/revenue", params={"date_from": "not-a-date"})
    assert resp.status_code == 400


def test_revenue_inverted_range_returns_400(client: TestClient) -> None:
    resp = client.get(
        "/revenue", params={"date_from": "2026-01-07", "date_to": "2026-01-05"}
    )
    assert resp.status_code == 400


def test_revenue_bad_currency_length_returns_422(client: TestClient) -> None:
    # currency must be exactly 3 chars -> FastAPI validation error
    resp = client.get("/revenue", params={"currency": "US"})
    assert resp.status_code == 422


def test_ask_best_region(client: TestClient) -> None:
    resp = client.get("/ask", params={"q": "what was our best region?"})
    assert resp.status_code == 200
    body = resp.json()
    # Europe (208) beats North America (200) and APAC (50)
    assert "Europe" in body["answer"]
    assert body["interpreted_as"]["dimension"] == "region"
