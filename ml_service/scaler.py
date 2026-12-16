"""
Robust feature scaler: (x - median) / IQR, fitted on clean training data.

Plain numpy (no sklearn) so the live service has no extra dependency, and it
serializes to JSON so the artifact is human-readable.
"""
import numpy as np


class RobustScaler:
    MIN_SCALE = 0.01

    def __init__(self, center=None, scale=None, clip=20.0):
        self.center = None if center is None else np.asarray(center, dtype=np.float64)
        self.scale = None if scale is None else np.asarray(scale, dtype=np.float64)
        # Scaled values are clipped to +/-clip so one feature with a tiny
        # scale can't dominate the MSE by orders of magnitude (20^2 is
        # already far beyond any normal reconstruction error).
        self.clip = clip

    def fit(self, X):
        X = np.asarray(X, dtype=np.float64)
        q25, q50, q75 = np.percentile(X, [25, 50, 75], axis=0)
        iqr = q75 - q25
        # A feature that is constant over the middle 50% of the data (e.g. a
        # rare indicator like self_trade) has IQR 0: fall back to its std.
        # If it never varied at all in training, any deviation is maximally
        # surprising, so give it a small scale (MIN_SCALE) rather than 1 --
        # otherwise a never-seen 0->1 flip would barely move the MSE.
        std = X.std(axis=0)
        scale = np.where(iqr > 1e-12, iqr, np.where(std > 1e-12, std, self.MIN_SCALE))
        self.center, self.scale = q50, scale
        return self

    def transform(self, X):
        Z = (np.asarray(X, dtype=np.float64) - self.center) / self.scale
        if self.clip is not None:
            Z = np.clip(Z, -self.clip, self.clip)
        return Z.astype(np.float32)

    def inverse_transform(self, Z):
        return np.asarray(Z, dtype=np.float64) * self.scale + self.center

    def to_dict(self):
        return {"type": "robust", "center": self.center.tolist(), "scale": self.scale.tolist(),
                "clip": self.clip}

    @classmethod
    def from_dict(cls, d):
        if d.get("type") != "robust":
            raise ValueError(f"unknown scaler type {d.get('type')!r}")
        return cls(d["center"], d["scale"], d.get("clip"))

    @classmethod
    def identity(cls, n_features):
        return cls(np.zeros(n_features), np.ones(n_features), clip=None)
