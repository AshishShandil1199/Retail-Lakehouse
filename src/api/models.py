"""Pydantic response models for the revenue API."""
from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class RevenueRow(BaseModel):
    order_date: str = Field(..., examples=["2026-01-05"])
    region: str = Field(..., examples=["Europe"])
    category: str = Field(..., examples=["Electronics"])
    currency: str = Field(..., examples=["USD"])
    revenue_native: float = Field(..., description="Revenue in the order currency")
    revenue_usd: float = Field(..., description="Currency-normalised revenue (USD)")
    order_count: int


class RevenueFilters(BaseModel):
    region: Optional[str] = None
    category: Optional[str] = None
    currency: Optional[str] = None
    date_from: Optional[str] = None
    date_to: Optional[str] = None


class RevenueResponse(BaseModel):
    filters: RevenueFilters
    row_count: int
    total_revenue_usd: float
    results: list[RevenueRow]


class HealthResponse(BaseModel):
    status: str
    gold_available: bool


class AskResponse(BaseModel):
    question: str
    answer: str
    interpreted_as: dict
    generated_sql: str
    note: str
