CREATE DATABASE IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.fraud_alerts_raw
(
    transaction_id String,
    client_id String,
    amount Float64,
    currency LowCardinality(String),
    fraud_reason LowCardinality(String),
    event_time DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(event_time)
ORDER BY transaction_id;

-- FINAL provides a logically deduplicated read even before background merges.
CREATE VIEW IF NOT EXISTS analytics.fraud_alerts AS
SELECT transaction_id, client_id, amount, currency, fraud_reason,
       event_time, event_time AS alert_time
FROM analytics.fraud_alerts_raw FINAL;
