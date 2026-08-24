# Anomaly Detection Evaluation

Synthetic random-walk series, 2000 points, 40 injected ground-truth spikes (1.5-4.0% single-step moves). Models trained on the first 50% of the series, evaluated on the held-out second half. Seed fixed for reproducibility (seed=42).

| Metric | Isolation Forest | Z-score baseline |
|---|---|---|
| precision | 0.575 | 0.759 |
| recall | 1.0 | 0.957 |
| f1 | 0.73 | 0.846 |
| false_positive_rate | 0.0174 | 0.0072 |
| n_flagged | 40 | 29 |
| n_true_anomalies | 23 | 23 |

**Read as:** Isolation Forest vs. a simple rolling z-score threshold on returns, on the exact same held-out synthetic data and feature definition (`common/features.py`). Regenerate with `python -m ml.evaluate`.
