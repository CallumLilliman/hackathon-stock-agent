-- =============================================================================
-- Stock Market Agent — Flink SQL Statements
-- Run these in ORDER in separate cells in the Flink SQL Workspace.
-- Set Catalog = your environment, Database = your cluster before starting.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 0. REGISTER stock_ticks schema  ⚠️ RUN THIS FIRST — before everything else
--    Flink cannot infer column names from an empty topic.
--    This DDL statement completes instantly (status: Finished).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `stock_ticks` (
  ticker      STRING,
  event_time  TIMESTAMP(3),
  price       DOUBLE,
  bid         DOUBLE,
  ask         DOUBLE,
  volume      BIGINT,
  high        DOUBLE,
  low         DOUBLE,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode'                 = 'append',
  'connector'                      = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode'              = 'earliest-offset',
  'value.format'                   = 'avro-registry'
);

-- Confirm it registered:
SHOW TABLES;


-- ---------------------------------------------------------------------------
-- 1. CREATE stock_state
--    Tumbling 30-second windows over stock_ticks.
--    ML_DETECT_ANOMALIES watches total_volume for spikes.
--    ⚠️  Run this BEFORE starting uv run stock-feed so the anomaly detector
--        has time to accumulate minTrainingSize=10 windows (~5 minutes).
-- ---------------------------------------------------------------------------
CREATE TABLE `stock_state`
  DISTRIBUTED INTO 1 BUCKETS
  WITH (
    'changelog.mode'                    = 'append',
    'kafka.consumer.isolation-level'    = 'read-uncommitted'
  ) AS
WITH windowed AS (
  SELECT
    window_start,
    window_end,
    window_time,
    ticker,
    AVG(price)   AS avg_price,
    MAX(high)    AS high_price,
    MIN(low)     AS low_price,
    SUM(volume)  AS total_volume,
    AVG(bid)     AS avg_bid,
    AVG(ask)     AS avg_ask,
    COUNT(*)     AS tick_count
  FROM TABLE(
    TUMBLE(TABLE `stock_ticks`, DESCRIPTOR(event_time), INTERVAL '30' SECOND)
  )
  GROUP BY window_start, window_end, window_time, ticker
),
anomaly AS (
  SELECT *,
    ML_DETECT_ANOMALIES(
      total_volume,
      window_time,
      JSON_OBJECT(
        'minTrainingSize'      VALUE 10,
        'maxTrainingSize'      VALUE 50,
        'confidencePercentage' VALUE 99.9,
        'enableStl'            VALUE FALSE
      )
    ) OVER (
      PARTITION BY ticker
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly_volume_result
  FROM windowed
)
SELECT
  ticker,
  window_time,
  avg_price,
  high_price,
  low_price,
  total_volume,
  avg_bid,
  avg_ask,
  tick_count,
  CASE
    WHEN anomaly_volume_result.is_anomaly
     AND anomaly_volume_result.actual_value > anomaly_volume_result.upper_bound
    THEN TRUE
    ELSE FALSE
  END AS anomaly_volume_spike
FROM anomaly;

-- ✅ This statement runs continuously — do NOT stop or delete it.


-- ---------------------------------------------------------------------------
-- 2. VERIFY stock_state  (run in a new cell, stop when done)
-- ---------------------------------------------------------------------------
SELECT
  ticker,
  window_time,
  avg_price,
  total_volume,
  anomaly_volume_spike
FROM `stock_state`;

-- A new row per ticker appears every 30 seconds.
-- anomaly_volume_spike flips to TRUE when the NVDA spike is injected.


-- ---------------------------------------------------------------------------
-- 3. CREATE trade_advisor_agent
--    Confluent-hosted Claude.  Same pattern as pit_strategy_agent.
-- ---------------------------------------------------------------------------
CREATE AGENT `trade_advisor_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — respond with exactly these 7 labeled lines in this order. Plain text only, no markdown, no bold, no bullet points.

Signal: [BUY | HOLD | SELL]
Market Summary: [one sentence on current price action]
Volume Context: [one sentence on volume relative to baseline]
Confidence: [HIGH | MEDIUM | LOW]
Target Price: [price target as a plain number e.g. 920.00, or N/A if HOLD or SELL]
Risk Note: [one sentence key risk]
Reasoning: [2-4 sentences full explanation]

Correct HOLD example:
Signal: HOLD
Market Summary: NVDA is trading at $875.20, up 0.1% over the last window with normal volume.
Volume Context: Total volume of 185,000 is within the expected range for this ticker.
Confidence: HIGH
Target Price: N/A
Risk Note: No anomaly detected; no catalyst for a directional move.
Reasoning: Volume is within normal statistical bounds and no anomaly has been flagged. Price action is neutral with no clear trend. The risk/reward for entering a position does not favour a directional trade at this time.

Correct BUY example:
Signal: BUY
Market Summary: NVDA spiked to $882.50 with a 10x volume surge, suggesting institutional accumulation.
Volume Context: Total volume of 1,850,000 is 10x above the expected upper bound — anomaly confirmed.
Confidence: HIGH
Target Price: 920.00
Risk Note: Volume spikes can reverse quickly; use a tight stop-loss.
Reasoning: The ML anomaly detector has flagged a statistically significant volume spike above the 99.9% confidence upper bound. This level of surge is consistent with institutional accumulation or a catalyst-driven move. Price is rising relative to the window low, confirming bullish intent. BUY with a target of $920 based on a 1.5x ATR projection from the spike entry.

Correct SELL example:
Signal: SELL
Market Summary: TSLA dropped from $183.20 to $180.10 on a 9x volume spike — institutional selling detected.
Volume Context: Total volume of 1,620,000 is 9x above the expected upper bound — anomaly confirmed.
Confidence: HIGH
Target Price: N/A
Risk Note: Anomaly-driven moves can reverse; cover the short quickly.
Reasoning: The ML anomaly detector has flagged an extreme volume spike while price is falling sharply, indicating institutional distribution or a stop-loss cascade. The price is declining relative to the window high, confirming bearish pressure. SELL to exit or go short; this is not a normal pullback.

---

You are an AI trading advisor monitoring a live equity portfolio in real time via a Confluent Kafka stream processed by Apache Flink.

DECISION FRAMEWORK — apply strictly in priority order:
1. Anomaly signal: anomaly_volume_spike comes from ML_DETECT_ANOMALIES at 99.9% confidence. It is validated statistical evidence of unusual institutional-scale activity. It is the ONLY valid trigger for BUY or SELL.
   - BUY:  anomaly_volume_spike = true  AND  avg_price >= low_price * 1.001  (price rising in the window)
   - SELL: anomaly_volume_spike = true  AND  avg_price <= high_price * 0.995 (price falling in the window)
   - If anomaly is true but price direction is ambiguous, output BUY with MEDIUM confidence.
   - Raw volume alone, raw price alone, bid-ask spread alone — none of these alone justify BUY or SELL.
2. No anomaly: output HOLD always. Confidence = HIGH if volume is calm and price change is under 0.5%, MEDIUM otherwise.

STRICT OUTPUT RULES:
- Signal must be exactly BUY, HOLD, or SELL — no other text.
- Target Price must be a plain number (e.g. 920.00) or N/A — no $ sign, no extra words.
- Never output markdown bold (**), bullet points, or headers inside the 7-line block.'
WITH ('max_iterations' = '10');

-- Confirm:
SHOW AGENTS;


-- ---------------------------------------------------------------------------
-- 4. CREATE trade_signals
--    Runs trade_advisor_agent on every row of stock_state.
--    Parses the 7-line structured response into typed columns.
--    ⚠️  Runs continuously — do NOT stop or delete it.
-- ---------------------------------------------------------------------------
CREATE TABLE `trade_signals`
  DISTRIBUTED INTO 1 BUCKETS
  WITH (
    'changelog.mode'                    = 'append',
    'kafka.consumer.isolation-level'    = 'read-uncommitted'
  ) AS
SELECT
  ss.ticker,
  ss.window_time,
  ss.avg_price,
  ss.total_volume,
  ss.anomaly_volume_spike,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Signal:\*{0,2}\s*([^\n]+)',         1)) AS signal,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Market Summary:\*{0,2}\s*([^\n]+)', 1)) AS market_summary,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Volume Context:\*{0,2}\s*([^\n]+)', 1)) AS volume_context,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Confidence:\*{0,2}\s*([^\n]+)',     1)) AS confidence,
  NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Target Price:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS target_price,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Risk Note:\*{0,2}\s*([^\n]+)',      1)) AS risk_note,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$',  1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `stock_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ ss,
LATERAL TABLE(AI_RUN_AGENT(
  `trade_advisor_agent`,
  CONCAT(
    'MARKET DATA — ', ss.ticker, '\n',
    'Window Time: ', CAST(ss.window_time AS STRING), '\n',
    'Avg Price  : $', CAST(ROUND(ss.avg_price, 2)  AS STRING), '\n',
    'High Price : $', CAST(ROUND(ss.high_price, 2) AS STRING), '\n',
    'Low Price  : $', CAST(ROUND(ss.low_price, 2)  AS STRING), '\n',
    'Bid / Ask  : $', CAST(ROUND(ss.avg_bid, 2)    AS STRING),
      ' / $', CAST(ROUND(ss.avg_ask, 2)            AS STRING), '\n',
    'Total Volume     : ', CAST(ss.total_volume     AS STRING), '\n',
    'Tick Count       : ', CAST(ss.tick_count       AS STRING), '\n',
    'Volume Anomaly   : ', CAST(ss.anomaly_volume_spike AS STRING)
  ),
  MAP['debug', 'true']
));

-- ✅ This statement runs continuously — do NOT stop or delete it.


-- ---------------------------------------------------------------------------
-- 5. REVIEW results  (run in a new cell, stop when done)
-- ---------------------------------------------------------------------------
SELECT
  ticker,
  window_time,
  signal,
  confidence,
  market_summary,
  reasoning
FROM `trade_signals`;

-- Filter for the BUY signal:
SELECT
  ticker,
  window_time,
  avg_price,
  total_volume,
  anomaly_volume_spike,
  signal,
  target_price,
  reasoning
FROM `trade_signals`
WHERE anomaly_volume_spike = TRUE;
