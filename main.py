"""Log Anomaly Detector — FastAPI application."""
import io
import shutil
from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import StreamingResponse

from app.pipeline import run_pipeline, ingest, clean, feature_engineer
from app.detector import train, predict, get_anomaly_report
from app.database import init_db, save_run, save_anomalies, get_all_runs, get_run_anomalies, run_exists
from app.kafka_consumer import LogStreamConsumer

UPLOAD_DIR  = Path("uploads")
DEFAULT_LOG = Path("data/logs.csv")
MODEL_PATH  = Path("models/isolation_forest.pkl")

# Single consumer instance shared across requests
_consumer = LogStreamConsumer()


@asynccontextmanager
async def lifespan(app: FastAPI):
    UPLOAD_DIR.mkdir(exist_ok=True)
    init_db()
    if DEFAULT_LOG.exists() and not MODEL_PATH.exists():
        print("Auto-training on startup with default logs...")
        train(run_pipeline(str(DEFAULT_LOG)))
    yield


app = FastAPI(
    title="Log Anomaly Detector",
    description="ML-powered API to detect anomalous IPs from web server access logs.",
    version="2.0.0",
    lifespan=lifespan,
)


# ── helpers ──────────────────────────────────────────────────────────────────

def _save_upload(file: UploadFile) -> str:
    dest = UPLOAD_DIR / file.filename
    with open(dest, "wb") as f:
        shutil.copyfileobj(file.file, f)
    return str(dest)

def _resolve_log_path(file: UploadFile | None) -> str:
    if file:
        return _save_upload(file)
    if DEFAULT_LOG.exists():
        return str(DEFAULT_LOG)
    raise HTTPException(400, "No log file provided and no default log found.")


# ── core endpoints ────────────────────────────────────────────────────────────

@app.get("/")
def root():
    return {
        "service": "Log Anomaly Detector",
        "endpoints": {
            "POST /train":                "Train model on uploaded or default log file",
            "POST /analyze":              "Upload a log file and get anomaly report",
            "GET  /anomalies":            "Get anomalies from default log",
            "GET  /summary":              "Pipeline summary stats",
            "GET  /health":               "Health check",
            "GET  /history":              "All past analysis runs",
            "GET  /history/{run_id}":     "Anomalies for a specific run",
            "GET  /history/{run_id}/export": "Download run anomalies as CSV",
            "POST /stream/start":         "Start Kafka consumer",
            "POST /stream/stop":          "Stop Kafka consumer",
            "GET  /stream/status":        "Consumer status",
        }
    }


@app.get("/health")
def health():
    return {"status": "ok", "model_trained": MODEL_PATH.exists()}


@app.post("/train")
async def train_model(file: UploadFile = File(None)):
    log_path = _resolve_log_path(file)
    features = run_pipeline(log_path)
    results  = train(features)
    n        = int(results["is_anomaly"].sum())
    return {"status": "trained", "log_file": log_path,
            "total_ips": len(results), "anomalies_found": n}


@app.post("/analyze")
async def analyze(file: UploadFile = File(None)):
    if not MODEL_PATH.exists():
        raise HTTPException(400, "Model not trained. POST /train first.")
    log_path = _resolve_log_path(file)
    features = run_pipeline(log_path)
    results  = predict(features)
    report   = get_anomaly_report(results)

    run_id = save_run(log_file=log_path, total_ips=len(results), anomalies_found=len(report))
    if report:
        save_anomalies(run_id, report)

    return {"run_id": run_id, "total_ips_analyzed": len(results),
            "anomalies_detected": len(report), "anomalies": report}


@app.get("/anomalies")
def get_anomalies():
    if not DEFAULT_LOG.exists():
        raise HTTPException(400, "No default log found.")
    features = run_pipeline(str(DEFAULT_LOG))
    results  = train(features) if not MODEL_PATH.exists() else predict(features)
    report   = get_anomaly_report(results)

    run_id = save_run(log_file=str(DEFAULT_LOG), total_ips=len(results), anomalies_found=len(report))
    if report:
        save_anomalies(run_id, report)

    return {"run_id": run_id, "total_ips": len(results),
            "anomalies_detected": len(report), "anomalies": report}


@app.get("/summary")
def summary():
    if not DEFAULT_LOG.exists():
        raise HTTPException(400, "No default log found.")
    df       = clean(ingest(str(DEFAULT_LOG)))
    features = feature_engineer(df)
    return {
        "total_requests":       len(df),
        "unique_ips":           int(features["ip"].nunique()),
        "total_endpoints":      int(df["endpoint"].nunique()),
        "overall_error_rate":   round(float((df["status_code"] >= 400).mean()), 3),
        "avg_bytes_per_request": round(float(df["bytes_sent"].mean()), 1),
        "top_ips_by_requests":  (
            features.nlargest(5, "request_count")[["ip", "request_count"]]
            .to_dict(orient="records")
        ),
    }


# ── history endpoints (Phase 3) ───────────────────────────────────────────────

@app.get("/history")
def history():
    return {"runs": get_all_runs()}


@app.get("/history/{run_id}")
def history_run(run_id: int):
    if not run_exists(run_id):
        raise HTTPException(404, f"Run {run_id} not found.")
    return {"run_id": run_id, "anomalies": get_run_anomalies(run_id)}


@app.get("/history/{run_id}/export")
def export_run(run_id: int):
    if not run_exists(run_id):
        raise HTTPException(404, f"Run {run_id} not found.")
    records = get_run_anomalies(run_id)
    if not records:
        raise HTTPException(404, f"No anomalies recorded for run {run_id}.")

    import pandas as pd
    buf = io.StringIO()
    pd.DataFrame(records).to_csv(buf, index=False)
    buf.seek(0)

    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=run_{run_id}_anomalies.csv"},
    )


# ── streaming endpoints (Phase 4) ────────────────────────────────────────────

@app.post("/stream/start")
def stream_start():
    if _consumer.is_running:
        raise HTTPException(400, "Consumer already running. POST /stream/stop first.")
    _consumer.start()
    return {"status": "started"}


@app.post("/stream/stop")
def stream_stop():
    if not _consumer.is_running:
        raise HTTPException(400, "Consumer is not running.")
    _consumer.stop()
    return {"status": "stopped"}


@app.get("/stream/status")
def stream_status():
    return _consumer.get_status()
