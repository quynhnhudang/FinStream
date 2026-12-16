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

CREATE INDEX IF NOT EXISTS idx_anomalies_symbol_time
    ON anomalies (symbol, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_detected_at
    ON anomalies (detected_at DESC);
