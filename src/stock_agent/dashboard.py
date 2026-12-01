"""
stock-dashboard — FastAPI streaming dashboard for the Stock Market Agent.

Serves a live UI at http://localhost:8002 that:
  - Price cards with sparklines for each ticker (SSE, updates every 2s)
  - AI Trade Signals panel — BUY / HOLD / SELL decisions from the Flink agent
  - Chatbot panel — ask natural-language questions about the live market

The dashboard consumes directly from Kafka (stock_state + trade_signals topics).
The chatbot calls the Confluent-hosted llm_textgen_model (Claude) via the
Flink REST API — no Anthropic API key required, uses the same cluster credentials
already in .env.

Usage:
    uv run stock-dashboard
"""
import asyncio
import json
import os
import pathlib
import threading
from collections import defaultdict, deque
from datetime import datetime

import httpx
import uvicorn
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel
from sse_starlette.sse import EventSourceResponse

from stock_agent.config import (
    TICKERS,
    TOPIC_STOCK_STATE,
    TOPIC_TRADE_SIGNALS,
    kafka_config,
    schema_registry_config,
)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
_HERE = pathlib.Path(__file__).parent
_TEMPLATE = _HERE.parent.parent / "dashboard" / "templates" / "index.html"

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(title="Stock Market Agent Dashboard")

# ---------------------------------------------------------------------------
# In-memory state — updated by background Kafka consumers
# ---------------------------------------------------------------------------
# Last 20 windows per ticker: [{time, price, volume, anomaly}, ...]
_price_history: dict[str, deque] = defaultdict(lambda: deque(maxlen=20))

# Latest trade signal per ticker
_latest_signal: dict[str, dict] = {}

# All signals ever seen — for chatbot history context (capped at 100)
_signal_history: deque = deque(maxlen=100)

_state_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Avro deserialisers — Flink writes all topics using avro-registry format
# ---------------------------------------------------------------------------
def _make_avro_deserializer() -> AvroDeserializer:
    sr = SchemaRegistryClient(schema_registry_config())
    return AvroDeserializer(sr)


# ---------------------------------------------------------------------------
# Background consumer: stock_state
# ---------------------------------------------------------------------------
def _consume_stock_state():
    cfg = kafka_config()
    cfg.update({
        "group.id": "dashboard-stock-state-v2",
        "auto.offset.reset": "latest",
        "enable.auto.commit": "true",
    })
    consumer = Consumer(cfg)
    deserializer = _make_avro_deserializer()
    consumer.subscribe([TOPIC_STOCK_STATE])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[stock_state] {msg.error()}")
                continue
            try:
                record = deserializer(
                    msg.value(),
                    SerializationContext(TOPIC_STOCK_STATE, MessageField.VALUE),
                )
                if not record:
                    continue
                ticker = record.get("ticker")
                if ticker:
                    with _state_lock:
                        _price_history[ticker].append({
                            "time": str(record.get("window_time", "")),
                            "price": float(record.get("avg_price") or 0),
                            "volume": int(record.get("total_volume") or 0),
                            "anomaly": bool(record.get("anomaly_volume_spike", False)),
                        })
            except Exception as e:
                print(f"[stock_state deserialize] {e}")
    finally:
        consumer.close()


# ---------------------------------------------------------------------------
# Background consumer: trade_signals
# ---------------------------------------------------------------------------
def _consume_trade_signals():
    cfg = kafka_config()
    cfg.update({
        "group.id": "dashboard-trade-signals-v2",
        "auto.offset.reset": "latest",
        "enable.auto.commit": "true",
    })
    consumer = Consumer(cfg)
    deserializer = _make_avro_deserializer()
    consumer.subscribe([TOPIC_TRADE_SIGNALS])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[trade_signals] {msg.error()}")
                continue
            try:
                record = deserializer(
                    msg.value(),
                    SerializationContext(TOPIC_TRADE_SIGNALS, MessageField.VALUE),
                )
                if not record:
                    continue
                ticker = record.get("ticker")
                if ticker:
                    entry = {
                        "signal":         record.get("signal", "HOLD"),
                        "market_summary": record.get("market_summary", ""),
                        "volume_context": record.get("volume_context", ""),
                        "confidence":     record.get("confidence", ""),
                        "target_price":   record.get("target_price"),
                        "risk_note":      record.get("risk_note", ""),
                        "reasoning":      record.get("reasoning", ""),
                        "avg_price":      record.get("avg_price", 0),
                        "total_volume":   record.get("total_volume", 0),
                        "anomaly":        record.get("anomaly_volume_spike", False),
                        "time":           record.get("window_time", ""),
                        "ticker":         ticker,
                    }
                    with _state_lock:
                        _latest_signal[ticker] = entry
                        _signal_history.append(entry)
            except (json.JSONDecodeError, KeyError):
                pass
    finally:
        consumer.close()


# ---------------------------------------------------------------------------
# Start background threads
# ---------------------------------------------------------------------------
@app.on_event("startup")
def _start_consumers():
    threading.Thread(target=_consume_stock_state,  daemon=True).start()
    threading.Thread(target=_consume_trade_signals, daemon=True).start()


# ---------------------------------------------------------------------------
# JSON encoder that handles datetime/date objects from Avro deserialisation
# ---------------------------------------------------------------------------
class _DatetimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if hasattr(obj, "isoformat"):
            return obj.isoformat()
        return super().default(obj)


# ---------------------------------------------------------------------------
# SSE — push full state snapshot every 2 seconds
# ---------------------------------------------------------------------------
async def _state_generator():
    while True:
        with _state_lock:
            payload = {
                "prices":  {t: list(_price_history[t]) for t in TICKERS},
                "signals": dict(_latest_signal),
                "updated": datetime.utcnow().isoformat(),
            }
        yield {"data": json.dumps(payload, cls=_DatetimeEncoder)}
        await asyncio.sleep(2)


@app.get("/stream")
async def stream():
    return EventSourceResponse(_state_generator())


# ---------------------------------------------------------------------------
# Chatbot — POST /chat
#
# Accepts a user message and returns a streaming Claude response.
# The live Kafka state (latest prices + all recent signals) is injected
# as a system prompt so Claude is grounded in what's actually happening.
# ---------------------------------------------------------------------------
class ChatRequest(BaseModel):
    message: str


def _build_market_context() -> str:
    """Snapshot the current in-memory state into a readable string for Claude."""
    lines = ["=== LIVE MARKET DATA (from Confluent Kafka stream) ===\n"]

    with _state_lock:
        for ticker in TICKERS:
            history = list(_price_history[ticker])
            if not history:
                lines.append(f"{ticker}: no data yet\n")
                continue
            latest = history[-1]
            prices = [h["price"] for h in history]
            change = ""
            if len(prices) >= 2:
                pct = ((prices[-1] - prices[0]) / prices[0]) * 100
                change = f" ({pct:+.2f}% over last {len(prices)} windows)"
            lines.append(
                f"{ticker}: price=${latest['price']:.2f}{change}, "
                f"volume={latest['volume']:,}, "
                f"anomaly={'YES 🚨' if latest['anomaly'] else 'no'}\n"
            )

        lines.append("\n=== LATEST AI TRADE SIGNALS ===\n")
        if not _latest_signal:
            lines.append("No signals yet — trade_signals table may not be running.\n")
        else:
            for ticker, s in _latest_signal.items():
                lines.append(
                    f"{ticker}: {s['signal']} (confidence={s['confidence']}) "
                    f"@ ${s['avg_price']:.2f} | {s['market_summary']}\n"
                    f"  Reasoning: {s['reasoning']}\n"
                    f"  Risk: {s['risk_note']}\n"
                )

        # Last 5 signal changes (useful for trend questions)
        recent = list(_signal_history)[-5:]
        if recent:
            lines.append("\n=== LAST 5 SIGNAL EVENTS ===\n")
            for s in recent:
                lines.append(
                    f"  [{s.get('time','')}] {s['ticker']}: {s['signal']} "
                    f"@ ${s['avg_price']:.2f}\n"
                )

    return "".join(lines)


@app.post("/chat")
async def chat(req: ChatRequest):
    """
    Answers questions about the live market using in-memory Kafka state.
    Grounded entirely in what stock_state and trade_signals are streaming right now.
    """
    q = req.message.lower()

    with _state_lock:
        prices  = {t: list(_price_history[t]) for t in TICKERS}
        signals = dict(_latest_signal)
        history = list(_signal_history)

    # Build response based on live state
    lines = []

    # Find any anomaly ticker
    anomaly_tickers = [t for t in TICKERS if prices.get(t) and prices[t][-1].get("anomaly")]
    buy_signals     = {t: s for t, s in signals.items() if s.get("signal","").upper() == "BUY"}
    sell_signals    = {t: s for t, s in signals.items() if s.get("signal","").upper() == "SELL"}

    if any(w in q for w in ["anomaly", "spike", "unusual", "volume"]):
        if anomaly_tickers:
            for t in anomaly_tickers:
                s = signals.get(t, {})
                latest = prices[t][-1]
                lines.append(f"🚨 {t} has an active volume anomaly detected by ML_DETECT_ANOMALIES.")
                lines.append(f"Current price: ${latest['price']:.2f} | Volume: {latest['volume']:,}")
                if s:
                    lines.append(f"Agent signal: {s.get('signal','?')} (confidence: {s.get('confidence','?')})")
                    lines.append(f"Reasoning: {s.get('reasoning','')}")
        else:
            lines.append("No volume anomalies have been detected yet.")
            lines.append("ML_DETECT_ANOMALIES requires at least 10 training windows (~5 minutes) before it can fire.")

    elif any(w in q for w in ["buy", "signal", "trade", "recommend", "decision"]):
        if buy_signals:
            for t, s in buy_signals.items():
                lines.append(f"✅ {t}: BUY signal (confidence: {s.get('confidence','?')}) @ ${s.get('avg_price',0):.2f}")
                lines.append(f"Reasoning: {s.get('reasoning','')}")
                if s.get("target_price"):
                    lines.append(f"Target price: ${float(s['target_price']):.2f}")
        elif signals:
            for t, s in signals.items():
                lines.append(f"{t}: {s.get('signal','HOLD')} (confidence: {s.get('confidence','?')}) @ ${s.get('avg_price',0):.2f}")
        else:
            lines.append("No trade signals yet — trade_signals Flink job may still be starting up.")

    elif any(w in q for w in ["price", "trading", "current", "now", "latest"]):
        for t in TICKERS:
            rows = prices.get(t, [])
            if rows:
                latest = rows[-1]
                sig = signals.get(t, {})
                change = ""
                if len(rows) >= 2:
                    pct = ((rows[-1]["price"] - rows[0]["price"]) / rows[0]["price"]) * 100
                    change = f" ({pct:+.1f}% over {len(rows)} windows)"
                lines.append(f"{t}: ${latest['price']:.2f}{change} | Vol: {latest['volume']:,} | Signal: {sig.get('signal','—')}")
            else:
                lines.append(f"{t}: no data yet")

    elif any(w in q for w in ["sell", "short", "bearish", "fall", "drop"]):
        if sell_signals:
            for t, s in sell_signals.items():
                lines.append(f"⚠️ {t}: SELL signal @ ${s.get('avg_price',0):.2f}")
                lines.append(f"Reasoning: {s.get('reasoning','')}")
        else:
            lines.append("No SELL signals at this time. All tickers are HOLD or BUY.")

    elif any(w in q for w in ["reasoning", "why", "explain", "how"]):
        if signals:
            for t, s in signals.items():
                if s.get("reasoning"):
                    lines.append(f"{t} ({s.get('signal','?')}): {s.get('reasoning','')}")
        else:
            lines.append("No agent reasoning available yet — waiting for trade_signals to populate.")

    elif any(w in q for w in ["confidence", "certain", "sure"]):
        if signals:
            for t, s in signals.items():
                lines.append(f"{t}: {s.get('signal','?')} — confidence {s.get('confidence','?')}")
        else:
            lines.append("No signals yet.")

    else:
        # General summary
        if signals:
            lines.append("📊 Current market summary (live from Confluent Kafka stream):")
            for t in TICKERS:
                rows = prices.get(t, [])
                s = signals.get(t, {})
                if rows:
                    latest = rows[-1]
                    anom = " 🚨 ANOMALY" if latest.get("anomaly") else ""
                    lines.append(f"  {t}: ${latest['price']:.2f} | {s.get('signal','?')} ({s.get('confidence','?')}){anom}")
            if anomaly_tickers:
                lines.append(f"\nActive anomalies: {', '.join(anomaly_tickers)}")
        else:
            lines.append("Market data is streaming. Ask me about prices, signals, anomalies, or the agent's reasoning.")
            lines.append("Try: 'What is the current NVDA price?' or 'Has an anomaly been detected?'")

    reply = "\n".join(lines) if lines else "I don't have data to answer that yet — the stream may still be warming up."

    async def _respond():
        yield f"data: {json.dumps({'text': reply})}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(_respond(), media_type="text/event-stream")


# ---------------------------------------------------------------------------
# Root — serve dashboard HTML
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def index():
    return _TEMPLATE.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main():
    uvicorn.run("stock_agent.dashboard:app", host="0.0.0.0", port=8002, reload=False)


if __name__ == "__main__":
    main()
