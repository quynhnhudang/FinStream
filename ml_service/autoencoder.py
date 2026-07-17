"""
Autoencoder for trade anomaly detection.

Encoder: 16 -> 8 -> 4 -> 2 (bottleneck), LeakyReLU. Decoder mirrors it.
Trained only on "normal" trades, so it reconstructs typical behavior well
and does worse on spoofing/wash-trading/fat-finger patterns it hasn't seen.
"""
import torch
import torch.nn as nn

INPUT_FEATURES = 16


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
    Adaptive anomaly cutoff: EMA of reconstruction loss +/- 3 std, updated
    online. Flagged points don't get folded into the baseline -- otherwise
    a run of anomalies just drags the mean up until they stop looking
    anomalous, which defeats the point.
    """

    def __init__(self, alpha: float = 0.05, warmup: int = 30):
        self.alpha = alpha
        self.warmup = warmup
        self.mean = 0.0
        self.var = 0.0
        self.n = 0

    def update_and_check(self, loss: float):
        self.n += 1
        if self.n == 1:
            self.mean = loss
            return False, float("inf")

        std = self.var ** 0.5
        threshold = self.mean + 3 * std
        is_anomaly = self.n > self.warmup and loss > threshold

        if not is_anomaly:
            delta = loss - self.mean
            self.mean += self.alpha * delta
            self.var = (1 - self.alpha) * (self.var + self.alpha * delta * delta)

        return is_anomaly, threshold
