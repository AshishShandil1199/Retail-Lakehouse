"""FastAPI service exposing the gold daily-revenue table.

Endpoints
---------
GET /health   - liveness + whether the gold table is queryable.
GET /revenue  - filtered daily revenue (region, category, currency, date range).
GET /ask      - GenAI stretch: natural-language question -> gold query (heuristic
                demo + documented LLM prompt template; see README).

Run locally:
    uvicorn src.api.main:app --reload
"""
from __future__ import annotations

from datetime import date, datetime

from fastapi import FastAPI, HTTPException, Query

from . import db
from .models import (
    AskResponse,
    HealthResponse,
    RevenueFilters,
    RevenueResponse,
    RevenueRow,
)

app = FastAPI(
    title="Retail Sales Lakehouse API",
    version="1.0.0",
    description="Serves the gold daily-revenue mart for BI and a future GenAI chatbot.",
)


def _parse_date(value: str | None, field: str) -> str | None:
    """Validate an optional ISO date and return it, or raise HTTP 400."""
    if value is None:
        return None
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"'{field}' must be an ISO date (YYYY-MM-DD), got '{value}'.",
        )
    return value


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    return HealthResponse(status="ok", gold_available=db.gold_available())


@app.get("/revenue", response_model=RevenueResponse)
def revenue(
    region: str | None = Query(default=None, max_length=64),
    category: str | None = Query(default=None, max_length=64),
    currency: str | None = Query(default=None, min_length=3, max_length=3),
    date_from: str | None = Query(default=None, description="ISO date YYYY-MM-DD"),
    date_to: str | None = Query(default=None, description="ISO date YYYY-MM-DD"),
) -> RevenueResponse:
    date_from = _parse_date(date_from, "date_from")
    date_to = _parse_date(date_to, "date_to")
    if date_from and date_to and date_from > date_to:
        raise HTTPException(
            status_code=400, detail="'date_from' must be <= 'date_to'."
        )

    if not db.gold_available():
        raise HTTPException(
            status_code=503,
            detail="Gold table not found. Build it first by running the "
            "Bronze, Silver, then Gold notebooks (or set GOLD_PATH).",
        )

    try:
        rows = db.query_revenue(
            region=region,
            category=category,
            currency=currency,
            date_from=date_from,
            date_to=date_to,
        )
    except Exception as exc:  # pragma: no cover - surface engine errors cleanly
        raise HTTPException(status_code=500, detail=f"Query failed: {exc}")

    results = [RevenueRow(**r) for r in rows]
    total_usd = round(sum(r.revenue_usd for r in results), 2)
    return RevenueResponse(
        filters=RevenueFilters(
            region=region,
            category=category,
            currency=currency,
            date_from=date_from,
            date_to=date_to,
        ),
        row_count=len(results),
        total_revenue_usd=total_usd,
        results=results,
    )


# --------------------------------------------------------------------------- #
# GenAI stretch endpoint (bonus). Heuristic NL->SQL demo + prompt template.    #
# --------------------------------------------------------------------------- #
_KNOWN_REGIONS = {"north america", "europe", "apac", "latam"}
_DIMENSIONS = {"region": "region", "category": "category"}

_LLM_PROMPT_TEMPLATE = """\
You are a SQL analyst for a retail 'sales lakehouse'. Translate the user's
question into a single DuckDB SQL query over ONE table `gold` with columns:
  order_date DATE, region VARCHAR, category VARCHAR, currency VARCHAR,
  revenue_native DOUBLE, revenue_usd DOUBLE, order_count INT.
Rules: always aggregate revenue with SUM(revenue_usd); never invent columns;
return only SQL. Question: {question}
"""


def _interpret(question: str) -> dict:
    """Tiny rule-based interpreter standing in for an LLM (see README)."""
    q = question.lower()
    dimension = "category" if "category" in q else "region"
    region_filter = next((r for r in _KNOWN_REGIONS if r in q), None)
    order = "ASC" if any(w in q for w in ("worst", "lowest", "least")) else "DESC"
    return {"dimension": dimension, "region_filter": region_filter, "order": order}


@app.get("/ask", response_model=AskResponse)
def ask(q: str = Query(..., min_length=3, max_length=256, description="NL question")):
    if not db.gold_available():
        raise HTTPException(status_code=503, detail="Gold table not found.")

    plan = _interpret(q)
    dim = _DIMENSIONS[plan["dimension"]]
    where = ""
    params: list = []
    if plan["region_filter"]:
        where = "WHERE lower(region) = ?"
        params.append(plan["region_filter"])

    generated_sql = (
        f"SELECT {dim} AS label, ROUND(SUM(revenue_usd), 2) AS revenue_usd "
        f"FROM {{gold}} {where} GROUP BY {dim} "
        f"ORDER BY revenue_usd {plan['order']} LIMIT 1"
    )

    try:
        row = db.query_one(generated_sql, params)
    except Exception as exc:  # pragma: no cover
        raise HTTPException(status_code=500, detail=f"Query failed: {exc}")

    if row is None:
        answer = "No data matched the question."
    else:
        label, value = row
        answer = (
            f"The {'best' if plan['order'] == 'DESC' else 'lowest'} "
            f"{plan['dimension']} is '{label}' with ${value:,.2f} USD in revenue."
        )

    return AskResponse(
        question=q,
        answer=answer,
        interpreted_as=plan,
        generated_sql=generated_sql,
        note=(
            "Demo uses a rule-based interpreter. In production, swap _interpret() "
            "for an LLM call using this prompt template, then execute the returned "
            "SQL read-only against the gold table:\n" + _LLM_PROMPT_TEMPLATE
        ),
    )
