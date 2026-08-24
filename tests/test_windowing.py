import numpy as np
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from common.features import compute_returns, rolling_volatility, build_feature_matrix


def test_compute_returns_basic():
    prices = [100, 110, 99, 99]
    rets = compute_returns(prices)
    assert rets[0] == 0.0
    assert np.isclose(rets[1], 0.10, atol=1e-6)         # (110-100)/100
    assert np.isclose(rets[2], (99 - 110) / 110, atol=1e-6)
    assert np.isclose(rets[3], 0.0, atol=1e-6)           # no change


def test_compute_returns_too_short():
    assert list(compute_returns([100])) == [0.0]
    assert list(compute_returns([])) == []


def test_rolling_volatility_zero_for_constant_returns():
    rets = np.array([0.01, 0.01, 0.01, 0.01, 0.01])
    vol = rolling_volatility(rets, window=3)
    assert np.allclose(vol, 0.0, atol=1e-9)


def test_rolling_volatility_window_respected():
    rets = np.array([0.0, 0.0, 0.0, 1.0, 0.0])
    vol = rolling_volatility(rets, window=2)
    # at index 3, window covers [rets[2], rets[3]] = [0.0, 1.0] -> std = 0.5
    assert np.isclose(vol[3], 0.5, atol=1e-6)


def test_build_feature_matrix_shape():
    prices = np.linspace(100, 110, 50)
    feats = build_feature_matrix(prices, window=10)
    assert feats.shape == (50, 2)


def test_build_feature_matrix_flags_larger_volatility_after_spike():
    stable = list(np.full(30, 100.0))
    spike = stable + [130.0] + list(np.full(20, 130.0))
    feats = build_feature_matrix(spike, window=10)
    spike_idx = 30
    assert feats[spike_idx, 1] > feats[10, 1]  # volatility at spike > volatility in stable region
