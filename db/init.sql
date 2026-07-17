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

CREATE INDEX IF NOT EXISTS idx_anomalies_symbol_time
    ON anomalies (symbol, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_detected_at
    ON anomalies (detected_at DESC);
