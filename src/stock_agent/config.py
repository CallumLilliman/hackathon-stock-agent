"""
Shared Kafka/Schema Registry config loaded from .env
"""
import os
from dotenv import load_dotenv

load_dotenv()


def kafka_config() -> dict:
    """Return confluent-kafka producer/consumer config for Confluent Cloud."""
    return {
        "bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["SASL_USERNAME"],
        "sasl.password": os.environ["SASL_PASSWORD"],
    }


def schema_registry_config() -> dict:
    return {
        "url": os.environ["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": (
            f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:"
            f"{os.environ['SCHEMA_REGISTRY_API_SECRET']}"
        ),
    }


# Topic names — change here if you rename them in Confluent Cloud
TOPIC_STOCK_TICKS = "stock_ticks"
TOPIC_STOCK_STATE = "stock_state"
TOPIC_TRADE_SIGNALS = "trade_signals"

# Tickers to simulate
TICKERS = ["AAPL", "TSLA", "NVDA"]

# Which ticker gets the volume spike (anomaly) and at what elapsed second
ANOMALY_TICKER = "NVDA"
ANOMALY_AFTER_SECONDS = 180  # ~3 minutes in — gives ML_DETECT_ANOMALIES time to train
