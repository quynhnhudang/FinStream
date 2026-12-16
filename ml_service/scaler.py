"""
Robust feature scaler: (x - median) / IQR, fitted on clean training data.

Plain numpy (no sklearn) so the live service has no extra dependency, and it
serializes to JSON so the artifact is human-readable.
"""
import numpy as np


class RobustScaler:
    def __init__(self, center=None, scale=None):
        self.center = None if center is None else np.asarray(center, dtype=np.float64)
        self.scale = None if scale is None else np.asarray(scale, dtype=np.float64)

    def fit(self, X):
        X = np.asarray(X, dtype=np.float64)
        q25, q50, q75 = np.percentile(X, [25, 50, 75], axis=0)
        iqr = q75 - q25
        # A feature that is constant over the middle 50% of the data (e.g. a
        # mostly-zero indicator) has IQR 0; fall back to std, then 1.
        std = X.std(axis=0)
        scale = np.where(iqr > 1e-12, iqr, np.where(std > 1e-12, std, 1.0))
        self.center, self.scale = q50, scale
        return self

    def transform(self, X):
        return ((np.asarray(X, dtype=np.float64) - self.center) / self.scale).astype(np.float32)

    def inverse_transform(self, Z):
        return np.asarray(Z, dtype=np.float64) * self.scale + self.center

    def to_dict(self):
        return {"type": "robust", "center": self.center.tolist(), "scale": self.scale.tolist()}

    @classmethod
    def from_dict(cls, d):
        if d.get("type") != "robust":
            raise ValueError(f"unknown scaler type {d.get('type')!r}")
        return cls(d["center"], d["scale"])

    @classmethod
    def identity(cls, n_features):
        return cls(np.zeros(n_features), np.ones(n_features))
