"""
stock-feed — simulated stock tick producer for Confluent Cloud.

Produces one tick per second per ticker to the `stock_ticks` topic using
Avro + Schema Registry serialisation — matching the pattern used by the
F1 lab's car_telemetry producer so Flink can read it with avro-registry.

Usage:
    uv run stock-feed
"""
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from rich.console import Console
from rich.table import Table

from stock_agent.config import (
    ANOMALY_AFTER_SECONDS,
    ANOMALY_TICKER,
    TICKERS,
    TOPIC_STOCK_TICKS,
    kafka_config,
    schema_registry_config,
)

console = Console()

# ---------------------------------------------------------------------------
# Avro schema — must match the Flink table definition exactly
# ---------------------------------------------------------------------------
# Exactly matches Flink's auto-generated avro-registry schema for stock_ticks
TICK_SCHEMA_STR = """{
  "type": "record",
  "name": "stock_ticks_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "ticker",     "type": ["null", "string"],  "default": null},
    {"name": "event_time", "type": ["null", {"type": "long", "logicalType": "local-timestamp-millis"}], "default": null},
    {"name": "price",      "type": ["null", "double"],  "default": null},
    {"name": "bid",        "type": ["null", "double"],  "default": null},
    {"name": "ask",        "type": ["null", "double"],  "default": null},
    {"name": "volume",     "type": ["null", "long"],    "default": null},
    {"name": "high",       "type": ["null", "double"],  "default": null},
    {"name": "low",        "type": ["null", "double"],  "default": null}
  ]
}"""

# ---------------------------------------------------------------------------
# Baseline price state per ticker
# ---------------------------------------------------------------------------
_BASE_PRICES: dict[str, float] = {
    "AAPL": 213.50,
    "TSLA": 182.30,
    "NVDA": 875.00,
}

_state: dict[str, dict] = {
    ticker: {
        "price": _BASE_PRICES.get(ticker, 100.0),
        "volume_baseline": random.randint(80_000, 200_000),
    }
    for ticker in TICKERS
}


# ---------------------------------------------------------------------------
# Tick generation
# ---------------------------------------------------------------------------
def _next_price(current: float) -> float:
    """Random walk with ±0.3% per tick."""
    return round(current * (1 + random.uniform(-0.003, 0.003)), 2)


def _make_tick(ticker: str, inject_anomaly: bool = False) -> dict:
    state = _state[ticker]
    state["price"] = _next_price(state["price"])
    price = state["price"]

    spread = round(price * random.uniform(0.0005, 0.002), 2)
    bid = round(price - spread / 2, 2)
    ask = round(price + spread / 2, 2)

    volume = (
        state["volume_baseline"] * random.randint(8, 12)
        if inject_anomaly
        else int(state["volume_baseline"] * random.uniform(0.7, 1.3))
    )

    event_time_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    return {
        "ticker":     ticker,
        "event_time": event_time_ms,
        "price":      price,
        "bid":        bid,
        "ask":        ask,
        "volume":     volume,
        "high":       round(price * random.uniform(1.0, 1.005), 2),
        "low":        round(price * random.uniform(0.995, 1.0), 2),
    }


# ---------------------------------------------------------------------------
# Delivery callback
# ---------------------------------------------------------------------------
def _on_delivery(err, msg):
    if err:
        console.print(f"[red]Delivery error:[/red] {err}")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def main():
    sr_client  = SchemaRegistryClient(schema_registry_config())
    serializer = AvroSerializer(sr_client, TICK_SCHEMA_STR)
    producer   = Producer(kafka_config())

    start_time = time.time()
    tick_count = 0
    anomaly_fired = False

    console.print("[bold green]📈 Stock feed started[/bold green]")
    console.print(f"  Tickers : {', '.join(TICKERS)}")
    console.print(f"  Topic   : {TOPIC_STOCK_TICKS}")
    console.print(f"  Anomaly : {ANOMALY_TICKER} spike in ~{ANOMALY_AFTER_SECONDS}s")
    console.print(f"  Format  : Avro + Schema Registry")
    console.print("  Press Ctrl-C to stop.\n")

    try:
        while True:
            elapsed = time.time() - start_time

            for ticker in TICKERS:
                inject = (
                    not anomaly_fired
                    and elapsed >= ANOMALY_AFTER_SECONDS
                    and ticker == ANOMALY_TICKER
                )
                tick = _make_tick(ticker, inject_anomaly=inject)

                if inject:
                    console.print(
                        f"[bold yellow]🚨 ANOMALY INJECTED — {ticker} "
                        f"volume={tick['volume']:,}[/bold yellow]"
                    )
                    anomaly_fired = True

                serialized = serializer(
                    tick,
                    SerializationContext(TOPIC_STOCK_TICKS, MessageField.VALUE),
                )
                producer.produce(
                    TOPIC_STOCK_TICKS,
                    key=ticker,
                    value=serialized,
                    on_delivery=_on_delivery,
                )

            producer.poll(0)
            tick_count += len(TICKERS)

            if tick_count % (10 * len(TICKERS)) == 0:
                table = Table(title="Live Prices", show_header=True, header_style="bold cyan")
                table.add_column("Ticker")
                table.add_column("Price", justify="right")
                table.add_column("Elapsed", justify="right")
                for t in TICKERS:
                    table.add_row(t, f"${_state[t]['price']:.2f}", f"{elapsed:.0f}s")
                console.print(table)

            time.sleep(1)

    except KeyboardInterrupt:
        console.print("\n[yellow]Stopping producer…[/yellow]")
    finally:
        producer.flush()
        console.print(f"[green]Done. Produced {tick_count} ticks total.[/green]")


if __name__ == "__main__":
    main()
