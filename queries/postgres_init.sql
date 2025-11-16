CREATE TABLE IF NOT EXISTS scores (
    transaction_id TEXT PRIMARY KEY,
    timestamp BIGINT,
    score NUMERIC,
    fraud_flag INTEGER
);
