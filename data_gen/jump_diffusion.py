"""
Merton jump-diffusion: dS = mu*S*dt + sigma*S*dW + J*S*dN

Plain GBM only has the drift + diffusion terms. The jump term (a Poisson
process triggering log-normal jumps) is what lets this produce flash-crash-
style discontinuities instead of just smooth random walks.
"""
import numpy as np


class MertonJumpDiffusion:
    def __init__(self, s0=150.0, mu=0.05, sigma=0.2, jump_intensity=5.0,
                 jump_mean=0.0, jump_std=0.03, seed=None):
        self.s0 = s0
        self.mu = mu
        self.sigma = sigma
        self.jump_intensity = jump_intensity  # lambda, expected jumps/year
        self.jump_mean = jump_mean
        self.jump_std = jump_std
        self.rng = np.random.default_rng(seed)
        self.s = s0

    def step(self, dt=1.0 / (252 * 6.5 * 3600)):
        """Advance by dt years. Default dt ~ one second of a trading day."""
        dW = self.rng.normal(0.0, np.sqrt(dt))
        diffusion = self.mu * self.s * dt + self.sigma * self.s * dW

        n_jumps = self.rng.poisson(self.jump_intensity * dt)
        jump_component = 0.0
        if n_jumps > 0:
            log_jump = self.rng.normal(self.jump_mean, self.jump_std, size=n_jumps).sum()
            jump_component = self.s * (np.exp(log_jump) - 1.0)

        self.s = max(0.01, self.s + diffusion + jump_component)
        return self.s

    def reset(self):
        self.s = self.s0
