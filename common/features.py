"""
Shared feature engineering — pure functions, no I/O.

Used by: consumer/stream_processor.py (live scoring), ml/train_isolation_forest.py
(offline training), ml/evaluate.py (evaluation), and dashboard/app.py's simulated
feed. Keeping this in one place means the exact same feature definition is used
everywhere a price series gets turned into model input — avoids train/serve skew.
"""
import numpy as np


def compute_returns(prices):
    """Simple returns: (p[t] - p[t-1]) / p[t-1], first element is 0."""
    arr = np.asarray(prices, dtype=float)
    if len(arr) < 2:
        return np.zeros_like(arr)
    prev = np.roll(arr, 1)
    rets = (arr - prev) / prev
    rets[0] = 0.0
    return rets


def rolling_volatility(returns, window=10):
    """Rolling std of returns over the trailing `window` points (expanding at the start)."""
    returns = np.asarray(returns, dtype=float)
    vol = np.zeros_like(returns)
    for i in range(len(returns)):
        lo = max(0, i - window + 1)
        vol[i] = np.std(returns[lo:i + 1])
    return vol


def build_feature_matrix(prices, window=10):
    """
    Turns a raw price series into a (n_samples, 2) feature matrix:
    [return, rolling_volatility]. This is the feature contract every
    model (Isolation Forest, baseline z-score) in this project uses.
    """
    rets = compute_returns(prices)
    vol = rolling_volatility(rets, window=window)
    return np.column_stack([rets, vol])
