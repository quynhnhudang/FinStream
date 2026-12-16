"""Prometheus metrics for ml_service (served at GET /metrics by api.py)."""
from prometheus_client import Counter, Gauge, Histogram

INFERENCE_SECONDS = Histogram(
    "ml_inference_seconds", "Autoencoder forward pass time per micro-batch (scaling + model).",
    buckets=(0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0))
INFERENCE_BATCH_SIZE = Histogram(
    "ml_inference_batch_size", "Trades per inference micro-batch.",
    buckets=(1, 2, 4, 8, 16, 32, 64, 128, 256, 512))
PIPELINE_LATENCY_SECONDS = Histogram(
    "ml_pipeline_latency_seconds", "Engine trade timestamp -> scored and broadcast (wall clock).",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
TRADES_SCORED = Counter("ml_trades_scored_total", "Trades scored.")
ANOMALIES = Counter("ml_anomalies_total", "Trades flagged as anomalous.", ["symbol"])
DUPLICATES_SKIPPED = Counter("ml_stream_entries_skipped_total",
                             "Stream entries acknowledged without handling (duplicate seq or malformed).")
WS_CLIENTS = Gauge("ml_ws_clients", "Connected WebSocket (dashboard) clients.")
WS_REJECTED = Counter("ml_ws_rejected_total", "WebSocket handshakes refused (bad token or origin).")
DB_CONNECTED = Gauge("ml_db_connected", "1 while the Postgres pool is up.")
DB_QUEUE_DEPTH = Gauge("ml_db_queue_depth", "Anomaly rows waiting to be written to Postgres.")
DB_WRITE_ERRORS = Counter("ml_db_write_errors_total", "Failed Postgres connects/writes (each retried with backoff).")
DB_DROPPED = Counter("ml_db_dropped_total", "Anomaly rows dropped because the write queue was full.")
