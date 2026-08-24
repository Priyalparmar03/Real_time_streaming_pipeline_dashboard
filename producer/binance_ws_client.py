"""
Connects to Binance's public combined WebSocket stream and yields
normalized trade ticks. No API key required — this endpoint is public.

Docs: https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams
"""
import asyncio
import json
import logging
from datetime import datetime, timezone

import websockets

logger = logging.getLogger("binance_ws_client")

BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"


def build_stream_url(symbols):
    """symbols: list like ['btcusdt', 'ethusdt'] -> combined stream URL."""
    streams = "/".join(f"{s.lower()}@trade" for s in symbols)
    return f"{BINANCE_WS_BASE}?streams={streams}"


def normalize_trade(raw_msg: dict) -> dict:
    """
    Binance combined-stream payload shape:
    {"stream": "btcusdt@trade", "data": {"s": "BTCUSDT", "p": "..." , "q": "...", "T": ...}}
    """
    data = raw_msg["data"]
    return {
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time_ms": int(data["T"]),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }


async def stream_ticks(symbols, on_tick, max_retries=None):
    """
    Connects to Binance and calls `on_tick(normalized_dict)` for every trade.
    Reconnects with exponential backoff on disconnect — a live market feed
    WILL drop occasionally, so this is not optional for a real pipeline.
    """
    url = build_stream_url(symbols)
    attempt = 0
    while max_retries is None or attempt < max_retries:
        try:
            logger.info("Connecting to %s", url)
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                attempt = 0  # reset backoff after a successful connection
                async for raw in ws:
                    msg = json.loads(raw)
                    if "data" not in msg:
                        continue
                    tick = normalize_trade(msg)
                    await on_tick(tick)
        except (websockets.ConnectionClosed, OSError) as e:
            attempt += 1
            backoff = min(30, 2 ** attempt)
            logger.warning("WS disconnected (%s). Reconnecting in %ss (attempt %d)", e, backoff, attempt)
            await asyncio.sleep(backoff)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    async def _print_tick(tick):
        print(tick)

    asyncio.run(stream_ticks(["btcusdt", "ethusdt", "solusdt"], _print_tick))
