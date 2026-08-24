"""
Flask dashboard for the real-time streaming + ML scoring pipeline.

In the full pipeline, this app queries ClickHouse (which is fed by the
Kafka consumer + ML scorer). To let you run and demo the dashboard
today without standing up Kafka/ClickHouse first, this file includes a
`SimulatedFeed` that generates realistic price ticks, rolling KPIs, an
anomaly detector (IsolationForest), and a log stream in a background
thread.

Two data-access backends are provided behind the same interface
(`kpis()`, `series_for()`, `logs_snapshot()`): SimulatedFeed (default,
no infra needed) and ClickHouseFeed (real storage layer, used once
Kafka/consumer/ClickHouse are running). Toggle with USE_CLICKHOUSE=true
in the environment. Routes and the frontend are unaware of which one
is active.
"""
import json
import os
import random
import threading
import time
from collections import deque
from datetime import datetime, timezone

import numpy as np
from dotenv import find_dotenv, load_dotenv
from flask import Flask, jsonify, render_template
from sklearn.ensemble import IsolationForest

# find_dotenv() walks up from the current directory, so this still finds
# .env at the project root even though app.py runs from inside dashboard/
load_dotenv(find_dotenv())

app = Flask(__name__)

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
WINDOW_SIZE = 300  # ticks kept per symbol for charting/scoring


# --- SWAP FOR CLICKHOUSE ---
# Everything in this class stands in for: Binance WS -> Kafka -> consumer
# aggregation -> ClickHouse. Replace with real components once built.
class SimulatedFeed:
    def __init__(self):
        self.lock = threading.Lock()
        self.series = {s: deque(maxlen=WINDOW_SIZE) for s in SYMBOLS}
        self.logs = deque(maxlen=200)
        self.anomaly_count = 0
        self.tick_count = 0
        self.start_time = time.time()
        self.price = {"BTCUSDT": 64000.0, "ETHUSDT": 3400.0, "SOLUSDT": 145.0}
        self.models = {s: IsolationForest(contamination=0.03, random_state=42) for s in SYMBOLS}
        self._warm_start()
        self._log("system", "Pipeline started — producer connected to Binance WS")
        threading.Thread(target=self._run, daemon=True).start()

    def _warm_start(self):
        # seed each symbol with synthetic history so the IsolationForest
        # has something to fit before live scoring begins
        for s in SYMBOLS:
            base = self.price[s]
            hist = []
            for _ in range(WINDOW_SIZE):
                base *= 1 + random.gauss(0, 0.0008)
                hist.append(base)
            self.price[s] = base
            feats = self._features(hist)
            self.models[s].fit(feats)
            for p in hist[-50:]:
                self.series[s].append({"t": time.time(), "price": p, "anomaly": False, "score": 0.0})

    @staticmethod
    def _features(prices):
        arr = np.array(prices)
        rets = np.diff(arr, prepend=arr[0]) / arr
        vol = np.array([np.std(rets[max(0, i - 10):i + 1]) for i in range(len(rets))])
        return np.column_stack([rets, vol])

    def _log(self, level, message):
        self.logs.appendleft({
            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "level": level,
            "message": message,
        })

    def _run(self):
        while True:
            for s in SYMBOLS:
                with self.lock:
                    drift = random.gauss(0, 0.0009)
                    if random.random() < 0.02:  # inject an occasional spike
                        drift += random.choice([1, -1]) * random.uniform(0.01, 0.03)
                        self._log("warn", f"{s} volatility spike detected in raw tick stream")
                    self.price[s] *= (1 + drift)

                    hist = [pt["price"] for pt in self.series[s]] + [self.price[s]]
                    feats = self._features(hist)
                    score = -self.models[s].score_samples(feats[-1:].reshape(1, -1))[0]
                    is_anom = bool(self.models[s].predict(feats[-1:].reshape(1, -1))[0] == -1)

                    self.series[s].append({
                        "t": time.time(),
                        "price": self.price[s],
                        "anomaly": is_anom,
                        "score": float(score),
                    })
                    self.tick_count += 1
                    if is_anom:
                        self.anomaly_count += 1
                        self._log("anomaly", f"{s} flagged anomaly — score {score:.3f}, price {self.price[s]:.2f}")
            time.sleep(1)

    def kpis(self):
        with self.lock:
            uptime = int(time.time() - self.start_time)
            latest = {s: (self.series[s][-1] if self.series[s] else None) for s in SYMBOLS}
            return {
                "ticks_processed": self.tick_count,
                "anomalies_flagged": self.anomaly_count,
                "anomaly_rate_pct": round(100 * self.anomaly_count / max(1, self.tick_count), 3),
                "symbols_active": len(SYMBOLS),
                "uptime_sec": uptime,
                "latest_prices": {s: (round(v["price"], 2) if v else None) for s, v in latest.items()},
                "throughput_per_sec": round(len(SYMBOLS) / 1.0, 2),
            }

    def series_for(self, symbol):
        with self.lock:
            return list(self.series.get(symbol, []))

    def logs_snapshot(self):
        with self.lock:
            return list(self.logs)


class ClickHouseFeed:
    """Real data-access layer, querying the storage layer the Kafka
    consumer + ML scorer write to. Same three-method interface as
    SimulatedFeed, so routes below don't change either way."""

    def __init__(self):
        import clickhouse_connect
        host = os.environ.get("CLICKHOUSE_HOST", "localhost")
        port = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
        db = os.environ.get("CLICKHOUSE_DB", "pipeline")
        self.client = clickhouse_connect.get_client(host=host, port=port, database=db)
        self.start_time = time.time()
        self._log_buffer = deque(maxlen=200)

    def kpis(self):
        totals = self.client.query(
            "SELECT count() AS ticks, sum(is_anomaly) AS anomalies FROM scored_ticks"
        ).result_rows[0]
        ticks, anomalies = totals[0] or 0, totals[1] or 0
        latest_rows = self.client.query(
            "SELECT symbol, argMax(mean_price, window_end_ms) AS price "
            "FROM scored_ticks GROUP BY symbol"
        ).result_rows
        return {
            "ticks_processed": int(ticks),
            "anomalies_flagged": int(anomalies),
            "anomaly_rate_pct": round(100 * anomalies / max(1, ticks), 3),
            "symbols_active": len(latest_rows),
            "uptime_sec": int(time.time() - self.start_time),
            "latest_prices": {row[0]: round(row[1], 2) for row in latest_rows},
            "throughput_per_sec": round(len(SYMBOLS) / 1.0, 2),
        }

    def series_for(self, symbol, limit=WINDOW_SIZE):
        rows = self.client.query(
            "SELECT window_end_ms, mean_price, is_anomaly, anomaly_score "
            "FROM scored_ticks WHERE symbol = {symbol:String} "
            "ORDER BY window_end_ms DESC LIMIT {limit:UInt32}",
            parameters={"symbol": symbol, "limit": limit},
        ).result_rows
        return [
            {"t": r[0] / 1000, "price": r[1], "anomaly": bool(r[2]), "score": r[3]}
            for r in reversed(rows)
        ]

    def logs_snapshot(self):
        # Reads the real pipeline_events table (system/warn/error/anomaly
        # rows written by the consumer via ClickHouseWriter.log_event) —
        # not just anomalies derived after the fact.
        rows = self.client.query(
            "SELECT ts, component, level, symbol, message FROM pipeline_events "
            "ORDER BY ts DESC LIMIT 100"
        ).result_rows
        return [
            {
                "ts": r[0].strftime("%H:%M:%S"),
                "level": r[2],
                "message": f"[{r[1]}] {r[4]}" if r[1] else r[4],
            }
            for r in rows
        ]


USE_CLICKHOUSE = os.environ.get("USE_CLICKHOUSE", "false").lower() == "true"

if USE_CLICKHOUSE:
    feed = ClickHouseFeed()
else:
    feed = SimulatedFeed()


# ---------------------------------------------------------------------
# Routes — these stay the same regardless of whether the data behind
# them is SimulatedFeed or real ClickHouse queries.
# ---------------------------------------------------------------------

@app.route("/")
def index():
    return render_template("index.html", symbols=SYMBOLS)


@app.route("/api/kpis")
def api_kpis():
    return jsonify(feed.kpis())


@app.route("/api/series/<symbol>")
def api_series(symbol):
    symbol = symbol.upper()
    return jsonify(feed.series_for(symbol))


@app.route("/api/logs")
def api_logs():
    return jsonify(feed.logs_snapshot())


if __name__ == "__main__":
    app.run(debug=True, port=5000)
