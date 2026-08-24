"""Pydantic models for the three record shapes flowing through the pipeline."""
from pydantic import BaseModel


class RawTick(BaseModel):
    symbol: str
    price: float
    quantity: float
    trade_time_ms: int
    ingested_at: str


class AggregateWindow(BaseModel):
    symbol: str
    window_end_ms: int
    mean_price: float
    ret: float              # return since previous window
    volatility: float       # rolling std of returns
    volume: float


class ScoredTick(BaseModel):
    symbol: str
    window_end_ms: int
    mean_price: float
    ret: float
    volatility: float
    volume: float
    anomaly_score: float
    is_anomaly: bool
