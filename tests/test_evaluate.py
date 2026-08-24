import sys
import os

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ml.evaluate import compute_metrics, generate_series


def test_compute_metrics_perfect_prediction():
    labels = np.array([0, 1, 0, 1, 0])
    preds = np.array([0, 1, 0, 1, 0])
    m = compute_metrics(preds, labels)
    assert m["precision"] == 1.0
    assert m["recall"] == 1.0
    assert m["f1"] == 1.0
    assert m["false_positive_rate"] == 0.0


def test_compute_metrics_all_flagged():
    labels = np.array([0, 1, 0, 1])
    preds = np.array([1, 1, 1, 1])
    m = compute_metrics(preds, labels)
    assert m["recall"] == 1.0
    assert m["precision"] == 0.5
    assert m["false_positive_rate"] == 1.0  # both true negatives got flagged


def test_generate_series_label_count_matches_spikes():
    prices, labels = generate_series(n_points=500, n_spikes=10, seed=1)
    assert len(prices) == len(labels) == 500
    assert labels.sum() == 10
