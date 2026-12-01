# 📈 Real-Time Stock Market Agent

> Built for the **Confluent Cloud Hackathon** · uses Confluent Intelligence, Streaming Agents, and Lightning Tables

---

## The problem

Stock trading desks and retail investors face the same challenge: **volume anomalies — the most reliable early signal of institutional moves — happen in seconds, but most tools surface them in minutes.** By the time a dashboard refreshes or an alert fires, the price has already moved.

**Who is affected:**
- Retail traders who can't afford Bloomberg terminals or quant desks
- Portfolio managers running rule-based strategies that miss statistical outliers
- Risk teams watching for sudden liquidity events across multiple tickers at once

**The measurable benefit:**
- Anomaly detection fires within the **same 30-second Flink window** the spike occurs — not on the next API poll
- Signals are **statistically validated** at 99.9% confidence via `ML_DETECT_ANOMALIES` — not simple threshold alerts
- A Confluent-hosted AI agent turns raw numbers into a **structured BUY / HOLD / SELL decision with reasoning** — no human analyst in the loop, no external API key required
- The entire pipeline from tick to signal runs **inside Confluent Cloud** — one platform, zero external services

---

## How it works

Live stock ticks stream into Kafka every second. Apache Flink aggregates them into 30-second windows and runs `ML_DETECT_ANOMALIES` on volume in real time. When a statistically significant volume spike is detected, a Confluent-hosted AI agent (`CREATE AGENT` + `AI_RUN_AGENT`) evaluates the price action and writes a structured signal — `BUY`, `HOLD`, or `SELL` — back into Kafka. A streaming dashboard surfaces every decision as it happens.

```
Python producer          Kafka              Flink SQL
(stock-feed)    →   stock_ticks   →   stock_state
                                     (30s windows +
                                      ML_DETECT_ANOMALIES)
                                            │
                                            ▼
                                    trade_advisor_agent
                                    (CREATE AGENT · AI_RUN_AGENT)
                                            │
                                            ▼
                    Dashboard  ←   trade_signals
                    (live SSE)     (BUY / HOLD / SELL
                                   + confidence + reasoning)
```

| Component | Technology |
|---|---|
| Message streaming | Confluent Cloud (Kafka) |
| Stream processing | Apache Flink SQL (CTAS) |
| Anomaly detection | `ML_DETECT_ANOMALIES` — Confluent Intelligence |
| Autonomous agent | `CREATE AGENT` + `AI_RUN_AGENT` — Confluent Intelligence |
| AI model | `llm_textgen_model` (Confluent-hosted LLM) |
| Historical queries | Lightning Tables |
| Dashboard | FastAPI + Server-Sent Events |

---

## Confluent Intelligence features used

- **`ML_DETECT_ANOMALIES`** — continuous statistical anomaly detection on volume at 99.9% confidence, running as a Flink window function
- **`CREATE AGENT`** — AI trading advisor defined and hosted entirely inside Confluent Cloud
- **`AI_RUN_AGENT`** — agent invoked on every Flink window row via a `LATERAL TABLE` join; no external API calls
- **`llm_textgen_model`** — Confluent-hosted LLM powering the agent
- **Lightning Tables** — SQL-queryable layer on top of live Kafka topics

---

## Project structure

```
hackathon-stock-agent/
├── src/stock_agent/
│   ├── config.py          # Kafka/SR credentials + ticker config
│   ├── producer.py        # uv run stock-feed
│   ├── dashboard.py       # uv run stock-dashboard (FastAPI + SSE)
│   └── reset.py           # uv run stock-reset
├── sql/
│   ├── statements.sql          # All Flink SQL in order — run section by section
│   ├── create_agent.sql        # Standalone CREATE AGENT for CLI use
│   └── create_trade_signals.sql # Standalone CREATE TABLE trade_signals for CLI use
├── dashboard/
│   └── templates/
│       └── index.html     # Dark-mode streaming UI
├── pyproject.toml         # Dependencies + uv entry points
├── .env.example           # Credentials template (copy to .env, never commit .env)
├── SETUP.md               # Step-by-step run card with clock targets
└── README.md              # This file
```

---

## Quickstart

### Prerequisites

- [`uv`](https://docs.astral.sh/uv/getting-started/installation/) — `curl -LsSf https://astral.sh/uv/install.sh | sh`
- A Confluent Cloud account with:
  - A Kafka cluster + Schema Registry
  - A Flink compute pool
  - `llm_textgen_model` deployed (one-click in the Confluent Cloud AI Models tab)
- The Confluent CLI — `confluent login` before running SQL statements

### Install

```bash
git clone https://github.com/YOUR_ORG/hackathon-stock-agent.git
cd hackathon-stock-agent
uv sync
```

### Configure

```bash
cp .env.example .env
# Fill in your Confluent Cloud credentials — see SETUP.md for where to find each value
```

### Run

**Terminal 1 — start the Flink jobs first** (paste from [`sql/statements.sql`](sql/statements.sql), sections 0–3):

```bash
# Section 0: CREATE TABLE stock_ticks
# Section 1: CREATE TABLE stock_state  ← start this BEFORE the producer
# Section 2: VERIFY stock_state
# Section 3: CREATE AGENT trade_advisor_agent
```

**Terminal 2 — stock data feed:**
```bash
uv run stock-feed
```

**Terminal 3 — dashboard:**
```bash
uv run stock-dashboard
# Open http://localhost:8002
```

**Terminal 4 — create trade_signals** (after stock_state has 10+ windows, ~5 min):
```bash
confluent flink statement create create-trade-signals \
  --environment <ENV_ID> \
  --compute-pool <POOL_ID> \
  --database <CLUSTER_NAME> \
  --cloud aws --region us-east-1 \
  --sql "$(cat sql/create_trade_signals.sql)"
```

> ⚠️ `ML_DETECT_ANOMALIES` needs **10 training windows (~5 minutes)** before it will fire. Start the Flink `stock_state` job before the producer. See **[SETUP.md](SETUP.md)** for exact clock targets.

---

## Extending to production

The Confluent infrastructure — Flink jobs, agent definition, topic schema — does not change between demo and production. Only the edges swap:

| Demo | Production swap |
|---|---|
| Python random-walk producer | [Polygon.io](https://polygon.io) or [Alpaca](https://alpaca.markets) WebSocket — same producer interface |
| Simulated tickers (NVDA, TSLA…) | Any equity, crypto, or FX pair |
| No trade execution | Downstream consumer reads `trade_signals` → calls broker API |

---

## Reset / re-run

```bash
uv run stock-reset   # wipes and recreates the stock_ticks topic
# Then re-run Flink SQL from Section 1 of sql/statements.sql
```
