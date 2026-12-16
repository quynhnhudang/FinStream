"""EMAThreshold robustness tests. Run: cd ml_service && pytest -q"""
import numpy as np
import pytest

from autoencoder import EMAThreshold


def _feed(ema, values):
    return np.array([ema.update_and_check(float(v))[0] for v in values])


@pytest.mark.parametrize("log_space", [False, True])
def test_short_burst_does_not_contaminate_baseline(log_space):
    rng = np.random.default_rng(0)
    ema = EMAThreshold(alpha=0.05, warmup=30, adapt_after=50, log_space=log_space)
    _feed(ema, rng.normal(1.0, 0.05, 500).clip(0.01))
    mean, var = ema.mean, ema.var

    burst = _feed(ema, np.full(49, 20.0))  # one shorter than adapt_after
    assert burst.all(), "every burst point should be flagged"
    assert (ema.mean, ema.var) == (mean, var), "burst leaked into the baseline"

    after = _feed(ema, rng.normal(1.0, 0.05, 200).clip(0.01))
    assert after.mean() < 0.02, "normal points after the burst should not alarm"


@pytest.mark.parametrize("log_space", [False, True])
def test_sustained_level_shift_eventually_stops_alarming(log_space):
    rng = np.random.default_rng(1)
    ema = EMAThreshold(alpha=0.05, warmup=30, adapt_after=50, adapt_alpha=0.01, log_space=log_space)
    _feed(ema, rng.normal(1.0, 0.05, 500).clip(0.01))
    shifted = _feed(ema, rng.normal(5.0, 0.25, 3000))
    assert shifted[:50].all(), "the shift itself must be flagged at first"
    assert shifted[-500:].mean() < 0.02, f"still alarming: {shifted[-500:].mean():.2%}"


def test_old_behaviour_would_alarm_forever():
    """Documents the bug being fixed: with adaptation disabled the same
    shift alarms indefinitely."""
    rng = np.random.default_rng(1)
    ema = EMAThreshold(adapt_after=10**9)
    _feed(ema, rng.normal(1.0, 0.05, 500))
    assert _feed(ema, rng.normal(5.0, 0.25, 3000))[-500:].all()


def test_interleaved_normals_reset_the_streak():
    """A burst pattern that keeps returning to normal never reaches
    adapt_after, so it never moves the baseline via the slow path."""
    rng = np.random.default_rng(2)
    ema = EMAThreshold(adapt_after=50)
    _feed(ema, rng.normal(1.0, 0.05, 500))
    for _ in range(20):
        _feed(ema, np.full(40, 20.0))
        _feed(ema, rng.normal(1.0, 0.05, 5))
    assert ema.mean < 1.2


def test_instant_sweep_does_not_trigger_adaptation():
    """Hundreds of flagged fills with the same timestamp (one order sweeping
    the book) must not count as a regime change; the same count spread over
    minutes must."""
    rng = np.random.default_rng(3)
    for spread_ms, should_adapt in ((0, False), (200, True)):
        ema = EMAThreshold(adapt_after=50, adapt_min_seconds=10)
        for i, v in enumerate(rng.normal(1.0, 0.05, 500)):
            ema.update_and_check(float(v), i * 200)
        mean = ema.mean
        t0 = 500 * 200
        for j in range(300):
            ema.update_and_check(20.0, t0 + j * spread_ms)
        assert (ema.mean > mean + 0.5) == should_adapt, (spread_ms, ema.mean)


def test_single_extreme_score_is_winsorized():
    ema = EMAThreshold(adapt_after=1, adapt_min_seconds=0)
    for v in np.random.default_rng(4).normal(1.0, 0.05, 500):
        ema.update_and_check(float(v))
    before = ema.mean
    ema.update_and_check(1e9)
    # step <= adapt_alpha * 2k * std ~= 0.01 * 6 * 0.05 = 0.003, not 1e7
    assert ema.mean - before < 0.01


def test_fallback_threshold_covers_warmup():
    ema = EMAThreshold(warmup=30, fallback_threshold=5.0)
    flags = _feed(ema, [1.0] * 5 + [27.0] + [1.0] * 5)
    assert flags.tolist() == [False] * 5 + [True] + [False] * 5
    assert ema.mean < 1.5                      # the flagged point stayed out
    no_fallback = EMAThreshold(warmup=30)
    assert not _feed(no_fallback, [1.0] * 5 + [27.0]).any()


def test_from_env():
    ema = EMAThreshold.from_env({"EMA_ALPHA": "0.1", "EMA_WARMUP": "5", "EMA_K": "4",
                                 "EMA_ADAPT_AFTER": "7", "EMA_ADAPT_ALPHA": "0.002",
                                 "EMA_ADAPT_MIN_SECONDS": "3",
                                 "EMA_LOG_SPACE": "true"})
    assert (ema.alpha, ema.warmup, ema.k, ema.adapt_after, ema.adapt_alpha, ema.adapt_min_ms,
            ema.log_space) == (0.1, 5, 4.0, 7, 0.002, 3000.0, True)
    d = EMAThreshold.from_env({})
    assert (d.alpha, d.warmup, d.k, d.adapt_after, d.log_space) == (0.05, 30, 3.0, 50, False)
