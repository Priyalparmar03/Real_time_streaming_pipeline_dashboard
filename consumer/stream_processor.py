"""
Consumes raw ticks from Kafka, maintains a per-symbol sliding window,
emits an aggregate every AGG_INTERVAL_SEC, scores it with the trained
model, and writes the scored record to ClickHouse.

This is intentionally a plain consumer loop with in-memory windowing
rather than a full stream-processing framework (PyFlink/Kafka Streams).
That's a documented trade-off (see README) — good enough for a single-
partition-per-symbol workload at this scale, with PyFlink flagged as
the natural next step if throughput or exactly-once semantics demand it.
"""
import json
import logging
import os
import time
from collections import defaultdict, deque

from dotenv import load_dotenv
from kafka import KafkaConsumer

from common.features import build_feature_matrix

load_dotenv()
from consumer.clickhouse_writer import ClickHouseWriter
from consumer.schemas import ScoredTick
from ml.scorer import AnomalyScorer

logger = logging.getLogger("stream_processor")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("PRICE_TICKS_TOPIC", "price-ticks")
GROUP_ID = os.environ.get("CONSUMER_GROUP", "stream-processor")
WINDOW_SIZE = int(os.environ.get("WINDOW_SIZE", "300"))       # ticks kept per symbol
AGG_INTERVAL_SEC = float(os.environ.get("AGG_INTERVAL_SEC", "2"))
BATCH_SIZE = int(os.environ.get("CLICKHOUSE_BATCH_SIZE", "50"))


def build_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )


def run():
    consumer = build_consumer()
    writer = ClickHouseWriter()
    scorer = AnomalyScorer()

    windows = defaultdict(lambda: deque(maxlen=WINDOW_SIZE))
    volumes = defaultdict(lambda: deque(maxlen=WINDOW_SIZE))
    last_emit = defaultdict(float)
    write_buffer = []
    raw_tick_buffer = []
    RAW_BATCH_SIZE = int(os.environ.get("RAW_TICK_BATCH_SIZE", "100"))

    logger.info("Consumer started: topic=%s group=%s", TOPIC, GROUP_ID)
    writer.log_event("consumer", "system", f"Consumer started (topic={TOPIC}, group={GROUP_ID})")

    for msg in consumer:
        tick = msg.value
        symbol = tick["symbol"]
        windows[symbol].append(tick["price"])
        volumes[symbol].append(tick["quantity"])

        # every raw tick is buffered for storage, independent of the
        # windowed-aggregate logic below — this preserves trade-level
        # data that would otherwise be lost once a window closes
        raw_tick_buffer.append(tick)
        if len(raw_tick_buffer) >= RAW_BATCH_SIZE:
            writer.write_raw_ticks(raw_tick_buffer)
            raw_tick_buffer = []

        now = time.time()
        if now - last_emit[symbol] < AGG_INTERVAL_SEC:
            continue
        last_emit[symbol] = now

        prices = list(windows[symbol])
        if len(prices) < 5:
            continue  # not enough history yet to score meaningfully

        feats = build_feature_matrix(prices)
        latest_feat = feats[-1]
        score, is_anomaly = scorer.score(latest_feat)

        record = ScoredTick(
            symbol=symbol,
            window_end_ms=tick["trade_time_ms"],
            mean_price=sum(prices[-10:]) / len(prices[-10:]),
            ret=float(latest_feat[0]),
            volatility=float(latest_feat[1]),
            volume=sum(list(volumes[symbol])[-10:]),
            anomaly_score=float(score),
            is_anomaly=bool(is_anomaly),
        )
        write_buffer.append(record)

        if is_anomaly:
            msg_text = f"{symbol} flagged anomaly — score {score:.3f}, price {prices[-1]:.2f}"
            logger.warning("ANOMALY %s score=%.3f price=%.2f", symbol, score, prices[-1])
            writer.log_event("scorer", "anomaly", msg_text, symbol=symbol)

        if len(write_buffer) >= BATCH_SIZE:
            writer.write_batch(write_buffer)
            writer.log_event("consumer", "system", f"Committed batch of {len(write_buffer)} scored windows")
            write_buffer = []


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
