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
