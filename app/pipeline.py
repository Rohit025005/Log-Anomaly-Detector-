"""Data pipeline: ingest raw logs → clean → feature engineer per IP."""
import pandas as pd
from pathlib import Path


def ingest(path: str) -> pd.DataFrame:
    df = pd.read_csv(path, parse_dates=["timestamp"])
    return df


def clean(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df)
    df = df.dropna(subset=["ip", "timestamp", "status_code", "bytes_sent"])
    df = df[df["ip"].str.match(r"^\d{1,3}(\.\d{1,3}){3}$")]  # valid IPv4 only
    df["status_code"] = pd.to_numeric(df["status_code"], errors="coerce")
    df["bytes_sent"] = pd.to_numeric(df["bytes_sent"], errors="coerce")
    df = df.dropna(subset=["status_code", "bytes_sent"])
    df["status_code"] = df["status_code"].astype(int)
    print(f"Cleaned: {before} → {len(df)} rows ({before - len(df)} dropped)")
    return df.reset_index(drop=True)


def feature_engineer(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate per-IP behavioral features for ML."""
    grp = df.groupby("ip")

    features = pd.DataFrame({
        "request_count":     grp.size(),
        "unique_endpoints":  grp["endpoint"].nunique(),
        "error_rate":        grp["status_code"].apply(lambda s: (s >= 400).mean()),
        "avg_bytes":         grp["bytes_sent"].mean(),
        "max_bytes":         grp["bytes_sent"].max(),
        "post_ratio":        grp["method"].apply(lambda m: (m == "POST").mean()),
        "time_span_minutes": grp["timestamp"].apply(
            lambda t: (t.max() - t.min()).total_seconds() / 60
        ),
    }).reset_index()

    # Requests per minute (burstiness) — avoid div/0 for single-request IPs
    features["req_per_minute"] = features["request_count"] / features["time_span_minutes"].replace(0, 1)

    return features


def run_pipeline(log_path: str) -> pd.DataFrame:
    df = ingest(log_path)
    df = clean(df)
    features = feature_engineer(df)
    print(f"Feature matrix: {features.shape[0]} IPs × {features.shape[1] - 1} features")
    return features
