"""
Batched ClickHouse writer. Batches, not per-row inserts — ClickHouse is
built for large batch writes and per-row inserts create excessive parts,
hurting merge performance. See storage/clickhouse_schema.sql for the DDL.
"""
import logging
import os

import clickhouse_connect

logger = logging.getLogger("clickhouse_writer")

CH_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CH_DB = os.environ.get("CLICKHOUSE_DB", "pipeline")
CH_TABLE = os.environ.get("CLICKHOUSE_TABLE", "scored_ticks")


class ClickHouseWriter:
    def __init__(self):
        self.client = clickhouse_connect.get_client(host=CH_HOST, port=CH_PORT, database=CH_DB)

    def write_batch(self, records):
        if not records:
            return
        rows = [
            [
                r.symbol,
                r.window_end_ms,
                r.mean_price,
                r.ret,
                r.volatility,
                r.volume,
                r.anomaly_score,
                1 if r.is_anomaly else 0,
            ]
            for r in records
        ]
        columns = [
            "symbol", "window_end_ms", "mean_price", "ret",
            "volatility", "volume", "anomaly_score", "is_anomaly",
        ]
        try:
            self.client.insert(CH_TABLE, rows, column_names=columns)
            logger.info("Wrote batch of %d rows to %s", len(rows), CH_TABLE)
        except Exception:
            logger.exception("ClickHouse batch write failed (%d rows dropped)", len(rows))

    def write_raw_ticks(self, ticks):
        """ticks: list of dicts as produced by producer/binance_ws_client.py
        (symbol, price, quantity, trade_time_ms)."""
        if not ticks:
            return
        rows = [[t["symbol"], t["price"], t["quantity"], t["trade_time_ms"]] for t in ticks]
        columns = ["symbol", "price", "qty", "trade_time_ms"]
        try:
            self.client.insert("raw_ticks", rows, column_names=columns)
        except Exception:
            logger.exception("ClickHouse raw_ticks write failed (%d rows dropped)", len(rows))

    def log_event(self, component, level, message, symbol=""):
        """Writes one structured event row. Used for producer connects,
        consumer batch commits, write failures, anomaly flags, etc. —
        this is the real backing store for the dashboard's Event Log
        panel, distinct from business data in scored_ticks."""
        try:
            self.client.insert(
                "pipeline_events",
                [[component, level, symbol, message]],
                column_names=["component", "level", "symbol", "message"],
            )
        except Exception:
            logger.exception("ClickHouse event log write failed: %s", message)
