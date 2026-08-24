"""
Evaluates anomaly detection quality against a synthetic but ground-truth-labeled
price series (real market data has no reliable anomaly labels, so this is the
standard workaround: inject known spikes into a realistic random-walk series
and check whether the detector recovers them).

Compares the project's Isolation Forest against a z-score baseline, on:
- Precision, recall, F1 for anomaly detection
- False positive rate under normal (non-spiked) conditions

Run: python -m ml.evaluate
Writes results to docs/evaluation_results.md
"""
import json
import os

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_score, recall_score, f1_score

from common.features import build_feature_matrix

RNG_SEED = 42
N_POINTS = 2000
N_SPIKES = 40
SPIKE_MAGNITUDE = (0.015, 0.04)  # 1.5%-4% single-step moves


def generate_series(n_points=N_POINTS, n_spikes=N_SPIKES, seed=RNG_SEED):
    rng = np.random.default_rng(seed)
    prices = [100.0]
    labels = [0]
    spike_indices = set(rng.choice(range(20, n_points), size=n_spikes, replace=False))

    for i in range(1, n_points):
        step = rng.normal(0, 0.0008)
        is_spike = i in spike_indices
        if is_spike:
            step += rng.choice([1, -1]) * rng.uniform(*SPIKE_MAGNITUDE)
        prices.append(prices[-1] * (1 + step))
        labels.append(1 if is_spike else 0)

    return np.array(prices), np.array(labels)


def evaluate_isolation_forest(feats, labels, contamination=0.03):
    train_size = int(len(feats) * 0.5)
    model = IsolationForest(contamination=contamination, random_state=RNG_SEED)
    model.fit(feats[:train_size])
    preds = (model.predict(feats[train_size:]) == -1).astype(int)
    return preds, labels[train_size:]


def evaluate_zscore_baseline(feats, labels, threshold=3.0, window=20):
    rets = feats[:, 0]
    preds = np.zeros(len(rets), dtype=int)
    for i in range(len(rets)):
        lo = max(0, i - window)
        hist = rets[lo:i] if i > 0 else rets[:1]
        mu, sigma = np.mean(hist), max(np.std(hist), 1e-8)
        z = abs(rets[i] - mu) / sigma
        preds[i] = int(z > threshold)
    train_size = int(len(feats) * 0.5)
    return preds[train_size:], labels[train_size:]


def compute_metrics(preds, labels):
    return {
        "precision": round(precision_score(labels, preds, zero_division=0), 3),
        "recall": round(recall_score(labels, preds, zero_division=0), 3),
        "f1": round(f1_score(labels, preds, zero_division=0), 3),
        "false_positive_rate": round(
            float(np.sum((preds == 1) & (labels == 0)) / max(1, np.sum(labels == 0))), 4
        ),
        "n_flagged": int(np.sum(preds)),
        "n_true_anomalies": int(np.sum(labels)),
    }


def main():
    prices, labels = generate_series()
    feats = build_feature_matrix(prices)

    if_preds, if_labels = evaluate_isolation_forest(feats, labels)
    zs_preds, zs_labels = evaluate_zscore_baseline(feats, labels)

    if_metrics = compute_metrics(if_preds, if_labels)
    zs_metrics = compute_metrics(zs_preds, zs_labels)

    results = {"isolation_forest": if_metrics, "zscore_baseline": zs_metrics,
               "config": {"n_points": N_POINTS, "n_spikes": N_SPIKES, "seed": RNG_SEED}}

    print(json.dumps(results, indent=2))

    docs_dir = os.path.join(os.path.dirname(__file__), "..", "docs")
    os.makedirs(docs_dir, exist_ok=True)
    md_path = os.path.join(docs_dir, "evaluation_results.md")
    with open(md_path, "w") as f:
        f.write("# Anomaly Detection Evaluation\n\n")
        f.write(
            f"Synthetic random-walk series, {N_POINTS} points, {N_SPIKES} injected "
            f"ground-truth spikes ({SPIKE_MAGNITUDE[0]*100:.1f}-{SPIKE_MAGNITUDE[1]*100:.1f}% "
            "single-step moves). Models trained on the first 50% of the series, "
            "evaluated on the held-out second half. Seed fixed for reproducibility "
            f"(seed={RNG_SEED}).\n\n"
        )
        f.write("| Metric | Isolation Forest | Z-score baseline |\n")
        f.write("|---|---|---|\n")
        for key in ["precision", "recall", "f1", "false_positive_rate", "n_flagged", "n_true_anomalies"]:
            f.write(f"| {key} | {if_metrics[key]} | {zs_metrics[key]} |\n")
        f.write(
            "\n**Read as:** Isolation Forest vs. a simple rolling z-score threshold "
            "on returns, on the exact same held-out synthetic data and feature "
            "definition (`common/features.py`). Regenerate with `python -m ml.evaluate`.\n"
        )
    print(f"\nWrote {md_path}")


if __name__ == "__main__":
    main()
