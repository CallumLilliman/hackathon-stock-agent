# Stock Market Agent — Hackathon Run Card

> **Target: deployed and showing a live BUY signal within 90 minutes.**
> Steps are ordered to get the clock ticking on the anomaly detector as early as possible.

---

## ⏱ Clock targets

| ✅ | By    | Milestone |
|----|-------|-----------|
| ☐  | 0:10  | Repo cloned, `.env` filled in, `uv sync` done |
| ☐  | 0:20  | `stock_ticks` topic created in Confluent Cloud |
| ☐  | 0:30  | `stock_state` Flink job **Running** ← most important |
| ☐  | 0:35  | `uv run stock-feed` running in Terminal 1 |
| ☐  | 0:50  | `trade_advisor_agent` created, `trade_signals` Flink job **Running** |
| ☐  | 1:00  | Dashboard running · Lightning Tables enabled · `uv run setup-rtce` done |
| ☐  | 1:30  | 🚨 Anomaly fires → BUY signal on dashboard + Claude Code can query via RTCE |

---

## Step 1 — Clone the repo and install dependencies  `[0:00 → 0:10]`

```bash
git clone https://github.com/YOUR_ORG/hackathon-stock-agent.git
cd hackathon-stock-agent
uv sync
```

> `uv sync` reads `pyproject.toml` and installs all dependencies into a local `.venv`. Should complete in under a minute.

**Prerequisites:** `git` and `uv` must be installed. If you completed the F1 lab today you already have both.
- Install uv: `curl -Lsf https://astral.sh/uv/install.sh | sh`

---

## Step 2 — Fill in credentials  `[0:05 → 0:10]`

```bash
cp .env.example .env
```

Open `.env` and fill in these values — everything is in Confluent Cloud:

| Variable | Where to find it in Confluent Cloud |
|---|---|
| `BOOTSTRAP_SERVERS` | Cluster → **Cluster Settings** → Endpoints → Bootstrap server |
| `SASL_USERNAME` | Cluster → **API Keys** → New key → copy API key |
| `SASL_PASSWORD` | Same key creation flow → copy API secret |
| `SCHEMA_REGISTRY_URL` | Environment page → **Schema Registry** tab → Endpoint URL |
| `SCHEMA_REGISTRY_API_KEY` | Environment page → Schema Registry → **API Keys** → New key |
| `SCHEMA_REGISTRY_API_SECRET` | Same key creation flow |
| `CONFLUENT_REST_ENDPOINT` | Flink → **Compute pools** → click pool → REST endpoint URL |
| `CONFLUENT_ENVIRONMENT_ID` | Environments page → click environment → ID in the URL (`env-xxxxx`) |
| `CONFLUENT_CLUSTER_ID` | Cluster → **Cluster Settings** → Cluster ID (`lkc-xxxxx`) |
| `CONFLUENT_ORG_ID` | Top-right menu → **Organisation settings** → Organisation ID |

> **No Anthropic key needed.** The chatbot uses the Confluent-hosted `llm_textgen_model` (Claude) already deployed in your environment — 100% Confluent Intelligence, no external API calls.
>
> **Reusing the F1 lab environment?** You already have a cluster, Schema Registry, and `llm_textgen_model` — just create a new Cluster API key for this project.

---

## Step 3 — Create the `stock_ticks` topic  `[0:10 → 0:20]`

In Confluent Cloud:

1. Go to your cluster → **Topics** → **Add topic**
2. Set **Topic name** = `stock_ticks`, **Partitions** = `1`
3. Click **Create with defaults** — everything else is fine

> `stock_state` and `trade_signals` are created automatically by Flink — do not create them manually.

---

## Step 4 — Start `stock_state` in Flink SQL ⚠️ DO THIS BEFORE STARTING THE FEED  `[0:20 → 0:30]`

> The anomaly detector needs **10 windows of training data (5 minutes)** before it fires.
> Starting this job is what starts that clock — do it now, before anything else.

1. Open [Flink SQL Workspace](https://confluent.cloud/go/flink) → select your environment
2. Click **Open SQL workspace**
3. Set **Catalog** = your environment name, **Database** = your cluster name
4. Paste **Section 0** (`CREATE TABLE stock_ticks`) into a new cell and click **Run** — wait for **Finished**
5. Paste **Section 1** (`CREATE TABLE stock_state`) into a new cell and click **Run** — wait for **Running**

---

## Step 5 — Start the stock data feed  `[0:30 → 0:35]`

Open **Terminal 1** in the `hackathon-stock-agent` folder:

```bash
uv run stock-feed
```

You'll see a price table every 10 seconds. **Leave this terminal running.**

```
Live Prices
┌────────┬──────────┬─────────┐
│ Ticker │    Price │ Elapsed │
├────────┼──────────┼─────────┤
│ AAPL   │ $213.84  │     10s │
│ TSLA   │ $182.11  │     10s │
│ NVDA   │ $876.42  │     10s │
└────────┴──────────┴─────────┘
```

> 🚨 The NVDA volume spike fires automatically after **180 seconds** (3 minutes).
> To shorten this for testing, change `ANOMALY_AFTER_SECONDS = 60` in `src/stock_agent/config.py`.

---

## Step 6 — Create the agent and trade signals in Flink SQL  `[0:35 → 0:50]`

Back in the **Flink SQL Workspace**, run each of these in a **new cell**:

**6a.** Verify `stock_state` is producing rows (paste Section 2 from `sql/statements.sql`):
```sql
SELECT ticker, window_time, avg_price, total_volume, anomaly_volume_spike
FROM `stock_state`;
```
You should see rows appearing. Click **Stop** in the cell when done.

**6b.** Create the agent (paste Section 3 — the `CREATE AGENT` block):
```sql
CREATE AGENT `trade_advisor_agent` ...
```
Confirm it exists: `SHOW AGENTS;`

**6c.** Create the signals table (paste Section 4 — the `CREATE TABLE trade_signals` block) in a new cell and click **Run**.
Wait for **Running** status. **Do not stop this cell.**

---

## Step 7 — Start the dashboard  `[0:50 → 1:00]`

Open **Terminal 2** in the `hackathon-stock-agent` folder:

```bash
uv run stock-dashboard
```

Open **[http://localhost:8002](http://localhost:8002)** in your browser.

| Panel | Unlocks when… |
|---|---|
| **Live Prices** (top) | `stock_state` is flowing — should be immediate |
| **Autonomous Trade Agent** (middle) | `trade_signals` is flowing — within ~60s of Step 6c |
| **Market Chatbot** (right) | Available immediately — type a question |

---

## Step 8 — Enable Lightning Tables  `[0:50 → 1:00]`

> **This is a hackathon requirement** — Lightning Tables must be enabled on your topics.
> Do this while `trade_signals` is starting up (it takes ~2 min per topic to provision).

For each of `stock_ticks`, `stock_state`, `trade_signals`:
1. Confluent Cloud → **Topics** → click the topic name
2. **Lightning Tables** column → **+ Enable** → **Enable** → wait until it says **Lightning Table is enabled** → **Done**

Then **switch to the `quickstart-streamhouse` folder** and register RTCE:
```bash
cd ~/quickstart-streamhouse   # or /mnt/c/... path on WSL
uv run setup-rtce
```

Enter `1` for Claude Code or `2` for Codex. This registers your stock topics as an MCP server so Claude Code or Cursor can query live Kafka data with natural language.

---

## Step 9 — Watch the BUY signal fire  `[~1:30]`

When the anomaly fires, Terminal 1 prints:
```
🚨 ANOMALY INJECTED — NVDA volume=1,837,420
```

Within ~60 seconds (one 30-second Flink window + agent response time):
- The NVDA price card border turns **red** with a `🚨 ANOMALY` badge
- The **Autonomous Trade Agent** panel shows a green **BUY** badge for NVDA
- Click **▸ Show reasoning** to see Claude's full explanation
- Ask the **chatbot**: *"Why did the agent issue a BUY on NVDA?"*
- Ask Claude Code via RTCE: *"What was the agent's reasoning for the NVDA BUY signal?"*

---

## Run again / reset

Stop both terminals with **Ctrl-C**, then:

```bash
uv run stock-reset
```

Then re-run from **Step 4** (Flink SQL → `stock_state` first).

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `stock_state` has no rows | Make sure `uv run stock-feed` is running AND the Flink job shows **Running** (not Pending) |
| Anomaly never fires | It needs 10 × 30s windows = 5 min of training. Only fires if `stock_state` was Running before the feed started. Use `ANOMALY_AFTER_SECONDS = 60` to test sooner. |
| `signal` column is `null` in `trade_signals` | Run `SELECT ticker, raw_response FROM trade_signals LIMIT 3`. If `raw_response` is empty, run `SHOW MODELS;` — `llm_textgen_model` must exist. |
| Dashboard price cards show "Waiting…" | Refresh after 15s. Check `.env` credentials are correct (no trailing spaces). |
| Chatbot returns an error | Check `CONFLUENT_REST_ENDPOINT`, `CONFLUENT_ENVIRONMENT_ID`, `CONFLUENT_CLUSTER_ID`, `CONFLUENT_ORG_ID` are all set in `.env`. Restart `uv run stock-dashboard` after editing. |
| Chatbot times out (>30s) | The Flink compute pool may be in sleep mode — open the Flink SQL Workspace to wake it, then try again. |
| Want to shorten the demo | Set `ANOMALY_AFTER_SECONDS = 60` in `config.py` — anomaly fires after 1 minute |
