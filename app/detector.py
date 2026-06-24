"""Anomaly detection using Isolation Forest."""
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
import joblib
from pathlib import Path

FEATURE_COLS = [
    "request_count", "unique_endpoints", "error_rate",
    "avg_bytes", "max_bytes", "post_ratio", "req_per_minute"
]

MODEL_PATH = Path(__file__).parent.parent / "models" / "isolation_forest.pkl"
SCALER_PATH = Path(__file__).parent.parent / "models" / "scaler.pkl"


def train(features: pd.DataFrame, contamination: float = 0.05) -> dict:
    X = features[FEATURE_COLS].fillna(0)

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    model = IsolationForest(
        n_estimators=100,
        contamination=contamination,
        random_state=42
    )
    model.fit(X_scaled)

    MODEL_PATH.parent.mkdir(exist_ok=True)
    joblib.dump(model, MODEL_PATH)
    joblib.dump(scaler, SCALER_PATH)

    predictions = model.predict(X_scaled)       # -1 = anomaly, 1 = normal
    scores = model.decision_function(X_scaled)  # lower = more anomalous

    results = features.copy()
    results["anomaly_score"] = scores
    results["is_anomaly"] = predictions == -1

    n_anomalies = results["is_anomaly"].sum()
    print(f"Detected {n_anomalies} anomalous IPs out of {len(results)}")
    return results


def predict(features: pd.DataFrame) -> pd.DataFrame:
    """Run inference using saved model."""
    if not MODEL_PATH.exists():
        raise FileNotFoundError("Model not trained yet. POST /train first.")

    model = joblib.load(MODEL_PATH)
    scaler = joblib.load(SCALER_PATH)

    X = features[FEATURE_COLS].fillna(0)
    X_scaled = scaler.transform(X)

    predictions = model.predict(X_scaled)
    scores = model.decision_function(X_scaled)

    results = features.copy()
    results["anomaly_score"] = np.round(scores, 4)
    results["is_anomaly"] = predictions == -1
    return results


def get_anomaly_report(results: pd.DataFrame) -> list[dict]:
    anomalies = results[results["is_anomaly"]].copy()
    anomalies = anomalies.sort_values("anomaly_score")  # lowest score = most anomalous

    report = []
    for _, row in anomalies.iterrows():
        reasons = []
        if row["error_rate"] > 0.3:
            reasons.append(f"high error rate ({row['error_rate']:.0%})")
        if row["req_per_minute"] > 5:
            reasons.append(f"burst traffic ({row['req_per_minute']:.1f} req/min)")
        if row["avg_bytes"] > 10000:
            reasons.append(f"large payload avg ({row['avg_bytes']:.0f} bytes)")
        if row["request_count"] > 50:
            reasons.append(f"high volume ({int(row['request_count'])} requests)")

        report.append({
            "ip": row["ip"],
            "anomaly_score": float(row["anomaly_score"]),
            "request_count": int(row["request_count"]),
            "error_rate": round(float(row["error_rate"]), 3),
            "req_per_minute": round(float(row["req_per_minute"]), 2),
            "avg_bytes": round(float(row["avg_bytes"]), 1),
            "reasons": reasons if reasons else ["unusual behavioral pattern"],
        })

    return report
