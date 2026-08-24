"""
Loads the most recently trained Isolation Forest (per ml/model_registry/latest.json)
and scores individual feature vectors. Falls back to a fresh, untrained-but-fitted
model on a short warm-up buffer if no registry entry exists yet, so the pipeline
degrades gracefully instead of crashing when it's run before the first training job.
"""
import json
import logging
import os

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest

logger = logging.getLogger("scorer")

REGISTRY_DIR = os.path.join(os.path.dirname(__file__), "model_registry")
LATEST_PATH = os.path.join(REGISTRY_DIR, "latest.json")


class AnomalyScorer:
    def __init__(self):
        self.model = self._load_latest()
        self._warmup_buffer = []
        self._warmup_size = 50

    def _load_latest(self):
        if os.path.exists(LATEST_PATH):
            with open(LATEST_PATH) as f:
                meta = json.load(f)
            logger.info("Loaded model version %s from %s", meta["version"], meta["model_path"])
            return joblib.load(meta["model_path"])
        logger.warning("No trained model found in registry — scorer will warm up on live data")
        return None

    def score(self, feature_vector):
        """Returns (anomaly_score, is_anomaly). Higher score = more anomalous."""
        feature_vector = np.asarray(feature_vector).reshape(1, -1)

        if self.model is None:
            self._warmup_buffer.append(feature_vector[0])
            if len(self._warmup_buffer) < self._warmup_size:
                return 0.0, False  # not enough data to score yet
            self.model = IsolationForest(contamination=0.03, random_state=42)
            self.model.fit(np.array(self._warmup_buffer))
            logger.info("Warm-up complete, fitted fallback model on %d samples", len(self._warmup_buffer))

        score = -self.model.score_samples(feature_vector)[0]   # higher = more anomalous
        is_anomaly = bool(self.model.predict(feature_vector)[0] == -1)
        return float(score), is_anomaly


class BaselineZScoreScorer:
    """
    Simple baseline for comparison in ml/evaluate.py: flags a point as
    anomalous if its |return| z-score (relative to a trailing window)
    exceeds a threshold. No training step, purely rule-based.
    """
    def __init__(self, threshold=3.0):
        self.threshold = threshold

    def score(self, feature_vector, rolling_mean=0.0, rolling_std=1e-8):
        ret = feature_vector[0]
        z = abs(ret - rolling_mean) / max(rolling_std, 1e-8)
        return float(z), bool(z > self.threshold)
