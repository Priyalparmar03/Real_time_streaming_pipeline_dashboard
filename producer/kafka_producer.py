"""
Bridges normalized Binance ticks into a Kafka topic (`price-ticks`),
keyed and partitioned by symbol so all ticks for one symbol land in
the same partition (preserves per-symbol ordering for the consumer).
"""
import asyncio
import json
import logging
import os

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

from producer.binance_ws_client import stream_ticks

load_dotenv()

logger = logging.getLogger("kafka_producer")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("PRICE_TICKS_TOPIC", "price-ticks")
SYMBOLS = os.environ.get("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",")


def build_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",              # wait for full ISR ack — favor durability over latency here
        retries=5,
        linger_ms=20,            # small batching window to reduce request overhead
    )


async def run():
    producer = build_producer()

    async def on_tick(tick: dict):
        try:
            producer.send(TOPIC, key=tick["symbol"], value=tick)
        except KafkaError:
            logger.exception("Failed to publish tick for %s", tick.get("symbol"))

    logger.info("Starting producer for symbols=%s -> topic=%s", SYMBOLS, TOPIC)
    try:
        await stream_ticks(SYMBOLS, on_tick)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
