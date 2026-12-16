-- FinStream anomaly log schema.
-- Populated by ml_service/service.py whenever the autoencoder + EMA
-- threshold flags a trade as anomalous.

CREATE TABLE IF NOT EXISTS anomalies (
    id           BIGSERIAL PRIMARY KEY,
    symbol       VARCHAR(16)      NOT NULL,
    price        NUMERIC(18, 4)   NOT NULL,
    quantity     INTEGER          NOT NULL,
    mse          DOUBLE PRECISION NOT NULL,
    threshold    DOUBLE PRECISION NOT NULL,
    detected_at  TIMESTAMPTZ      NOT NULL,
    created_at   TIMESTAMPTZ      NOT NULL DEFAULT now()
);

-- Order-level context (added with cancel/modify + trader ids). ALTER ... IF
-- NOT EXISTS so this file also upgrades an older database when re-run.
ALTER TABLE anomalies ADD COLUMN IF NOT EXISTS resting_order_id  BIGINT;
ALTER TABLE anomalies ADD COLUMN IF NOT EXISTS incoming_order_id BIGINT;
ALTER TABLE anomalies ADD COLUMN IF NOT EXISTS resting_trader    INTEGER;
ALTER TABLE anomalies ADD COLUMN IF NOT EXISTS incoming_trader   INTEGER;

-- Engine event seq (added with Redis Streams). The engine may re-send a
-- trade after a crash (same seq, same timestamp), and ml_service may re-handle
-- a trade it had not acknowledged; this index makes the insert idempotent.
-- detected_at is part of the key because seq restarts at 1 if the Redis
-- streams are ever wiped.
ALTER TABLE anomalies ADD COLUMN IF NOT EXISTS seq BIGINT;
CREATE UNIQUE INDEX IF NOT EXISTS uq_anomalies_seq_time
    ON anomalies (seq, detected_at);

CREATE INDEX IF NOT EXISTS idx_anomalies_symbol_time
    ON anomalies (symbol, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_detected_at
    ON anomalies (detected_at DESC);
