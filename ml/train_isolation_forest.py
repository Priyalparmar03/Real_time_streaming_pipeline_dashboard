"""
Trains an Isolation Forest on historical price data and saves a versioned
model artifact to ml/model_registry/. Run this offline, periodically, or
whenever you want to retrain on a fresh window of market history.

Usage:
    python -m ml.train_isolation_forest --source clickhouse
    python -m ml.train_isolation_forest --source csv --path historical_prices.csv
"""
import argparse
import json
import logging
import os
from datetime import datetime, timezone

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from common.features import build_feature_matrix

logger = logging.getLogger("train_isolation_forest")

REGISTRY_DIR = os.path.join(os.path.dirname(__file__), "model_registry")


def load_from_csv(path):
    df = pd.read_csv(path)
    return df["price"].to_numpy()


def load_from_clickhouse(symbol="BTCUSDT", limit=50000):
    import clickhouse_connect

    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        database=os.environ.get("CLICKHOUSE_DB", "pipeline"),
    )
    result = client.query(
        "SELECT mean_price FROM scored_ticks WHERE symbol = {symbol:String} "
        "ORDER BY window_end_ms DESC LIMIT {limit:UInt32}",
        parameters={"symbol": symbol, "limit": limit},
    )
    prices = [row[0] for row in result.result_rows][::-1]
    return np.array(prices)


def train(prices, contamination=0.03, random_state=42):
    feats = build_feature_matrix(prices)
    model = IsolationForest(contamination=contamination, random_state=random_state)
    model.fit(feats)
    return model


def save_model(model, symbol, contamination):
    os.makedirs(REGISTRY_DIR, exist_ok=True)
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    model_path = os.path.join(REGISTRY_DIR, f"isoforest_{symbol}_{version}.joblib")
    joblib.dump(model, model_path)

    meta_path = os.path.join(REGISTRY_DIR, "latest.json")
    with open(meta_path, "w") as f:
        json.dump({"symbol": symbol, "version": version, "model_path": model_path,
                    "contamination": contamination}, f, indent=2)

    logger.info("Saved model to %s and updated latest.json", model_path)
    return model_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["csv", "clickhouse"], default="csv")
    parser.add_argument("--path", default=None, help="CSV path (source=csv)")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--contamination", type=float, default=0.03)
    args = parser.parse_args()

    if args.source == "csv":
        if not args.path:
            raise SystemExit("--path is required when --source csv")
        prices = load_from_csv(args.path)
    else:
        prices = load_from_clickhouse(symbol=args.symbol)

    model = train(prices, contamination=args.contamination)
    save_model(model, args.symbol, args.contamination)
