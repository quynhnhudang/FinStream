"""
Autoencoder for trade anomaly detection.

Encoder: N -> 16 -> 8 -> 4 -> 2 (bottleneck), LeakyReLU, N = number of
features (features.N_FEATURES). Decoder mirrors it.
Trained only on "normal" trades, so it reconstructs typical behavior well
and does worse on spoofing/wash-trading/fat-finger patterns it hasn't seen.
"""
import math

import torch
import torch.nn as nn

INPUT_FEATURES = 24  # == features.N_FEATURES


class TradeAutoencoder(nn.Module):
    def __init__(self, input_dim: int = INPUT_FEATURES):
        super().__init__()
        self.encoder = nn.Sequential(
            nn.Linear(input_dim, 16), nn.LeakyReLU(0.1),
            nn.Linear(16, 8), nn.LeakyReLU(0.1),
            nn.Linear(8, 4), nn.LeakyReLU(0.1),
            nn.Linear(4, 2),
        )
        self.decoder = nn.Sequential(
            nn.Linear(2, 4), nn.LeakyReLU(0.1),
            nn.Linear(4, 8), nn.LeakyReLU(0.1),
            nn.Linear(8, 16), nn.LeakyReLU(0.1),
            nn.Linear(16, input_dim),
        )

    def forward(self, x):
        return self.decoder(self.encoder(x))

    def reconstruction_error(self, x):
        recon = self.forward(x)
        return torch.mean((x - recon) ** 2, dim=-1)


class EMAThreshold:
    """
    Adaptive anomaly cutoff: EMA mean + k * EMA std of the score, updated
    online.

    Flagged points normally don't get folded into the baseline -- otherwise
    a burst of anomalies drags the mean up until they stop looking
    anomalous. But never adapting means a permanent regime change alarms
    forever. Compromise: once `adapt_after` points in a row have been
    flagged -- and, when timestamps are passed, the streak has lasted at
    least `adapt_min_seconds` -- further flagged points are blended in with
    the much smaller `adapt_alpha`, so a sustained shift is absorbed while a
    short burst leaves no trace.

    The time condition matters in practice: one fat-finger order sweeping
    the book prints hundreds of anomalous fills within a millisecond, which
    a count-only rule mistakes for a regime change. Blended values are also
    winsorized at mean + 2k*std so a single extreme score can't yank the
    baseline.

    fallback_threshold (score units), if given, is used during warm-up:
    otherwise nothing can be flagged in a symbol's first `warmup` points.
    The service passes the trained model's calibrated p99 validation MSE.

    log_space=True tracks log(score) instead of score. Reconstruction MSE is
    heavy-tailed, and mean + k*std on the raw scale is dominated by the tail.
    The returned threshold is always in score units.
    """

    def __init__(self, alpha: float = 0.05, warmup: int = 30, k: float = 3.0,
                 adapt_after: int = 50, adapt_alpha: float = 0.01,
                 adapt_min_seconds: float = 10.0, log_space: bool = False,
                 fallback_threshold=None):
        self.alpha = alpha
        self.warmup = warmup
        self.k = k
        self.adapt_after = adapt_after
        self.adapt_alpha = adapt_alpha
        self.adapt_min_ms = adapt_min_seconds * 1000.0
        self.log_space = log_space
        self.fallback = fallback_threshold
        self.mean = 0.0
        self.var = 0.0
        self.n = 0
        self.seeded = False   # baseline mean initialised from a first normal point
        self.flag_streak = 0
        self.streak_start_ms = None

    @classmethod
    def from_env(cls, env=None, fallback_threshold=None):
        """Build from EMA_* environment variables (see README)."""
        import os
        env = os.environ if env is None else env
        return cls(
            alpha=float(env.get("EMA_ALPHA", 0.05)),
            warmup=int(env.get("EMA_WARMUP", 30)),
            k=float(env.get("EMA_K", 3.0)),
            adapt_after=int(env.get("EMA_ADAPT_AFTER", 50)),
            adapt_alpha=float(env.get("EMA_ADAPT_ALPHA", 0.01)),
            adapt_min_seconds=float(env.get("EMA_ADAPT_MIN_SECONDS", 10.0)),
            log_space=str(env.get("EMA_LOG_SPACE", "false")).lower() in ("1", "true", "yes"),
            fallback_threshold=fallback_threshold,
        )

    def _update(self, x: float, alpha: float):
        delta = x - self.mean
        self.mean += alpha * delta
        self.var = (1 - alpha) * (self.var + alpha * delta * delta)

    def threshold(self) -> float:
        t = self.mean + self.k * self.var ** 0.5
        return math.exp(t) if self.log_space else t

    def update_and_check(self, loss: float, timestamp_ms=None):
        x = math.log(max(loss, 1e-12)) if self.log_space else loss
        self.n += 1
        if self.n <= self.warmup and self.fallback is not None:
            # cold start: static calibrated cutoff; flagged points stay out
            # of the baseline just like after warm-up
            is_anomaly = loss > self.fallback
            if not is_anomaly:
                if not self.seeded:
                    self.mean, self.seeded = x, True
                else:
                    self._update(x, self.alpha)
            return is_anomaly, self.fallback
        if not self.seeded:
            self.mean, self.seeded = x, True
            return False, float("inf")

        std = self.var ** 0.5
        cutoff = self.mean + self.k * std
        is_anomaly = self.n > self.warmup and x > cutoff

        if not is_anomaly:
            self.flag_streak = 0
            self.streak_start_ms = None
            self._update(x, self.alpha)
        else:
            self.flag_streak += 1
            if self.streak_start_ms is None:
                self.streak_start_ms = timestamp_ms
            lasted = (timestamp_ms is None or self.streak_start_ms is None
                      or timestamp_ms - self.streak_start_ms >= self.adapt_min_ms)
            if self.flag_streak >= self.adapt_after and lasted:
                self._update(min(x, self.mean + 2 * self.k * std), self.adapt_alpha)

        return is_anomaly, (math.exp(cutoff) if self.log_space else cutoff)
