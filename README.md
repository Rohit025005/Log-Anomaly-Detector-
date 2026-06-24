# Log Anomaly Detector

ML-powered API to detect anomalous IPs from web server access logs using **Isolation Forest**.

## What it does

1. **Ingests** raw Apache-style access logs (CSV)
2. **Cleans** malformed entries, invalid IPs, non-numeric fields
3. **Feature engineers** per-IP behavioral signals: request volume, error rate, payload size, burstiness, POST ratio
4. **Trains** an Isolation Forest model to flag statistically anomalous IPs
5. **Serves** results via a FastAPI REST API

## Tech Stack

| Layer | Technology |
|---|---|
| API | FastAPI, Uvicorn |
| Pipeline | Pandas |
| ML Model | scikit-learn (Isolation Forest) |
| Persistence | joblib (model serialization) |
| Language | Python 3.10+ |

## Setup

```bash
git clone https://github.com/Rohit025005/log-anomaly-detector.git
cd log-anomaly-detector
pip install -r requirements.txt
```

## Usage

**1. Generate sample logs**
```bash
python data/generate_logs.py
```

**2. Start the API**
```bash
uvicorn main:app --reload
```
Model auto-trains on startup using `data/logs.csv`.

**3. API Endpoints**

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Health check + model status |
| POST | `/train` | Train model (optional: upload CSV) |
| POST | `/analyze` | Upload log CSV → get anomaly report |
| GET | `/anomalies` | Anomaly report from default log |
| GET | `/summary` | Pipeline stats (total requests, error rate, top IPs) |

**4. Example response from `/anomalies`**

```json
{
  "total_ips": 42,
  "anomalies_detected": 3,
  "anomalies": [
    {
      "ip": "10.0.0.99",
      "anomaly_score": -0.1823,
      "request_count": 18,
      "error_rate": 0.444,
      "req_per_minute": 3.6,
      "avg_bytes": 29500.0,
      "reasons": ["high error rate (44%)", "large payload avg (29500 bytes)"]
    }
  ]
}
```

## Project Structure

```
.
├── main.py                  # FastAPI app
├── requirements.txt
├── data/
│   ├── generate_logs.py     # Sample log generator
│   └── logs.csv             # Generated log data
├── app/
│   ├── pipeline.py          # Ingest → clean → feature engineer
│   └── detector.py          # Isolation Forest train/predict
└── models/
    ├── isolation_forest.pkl # Saved model
    └── scaler.pkl           # Saved StandardScaler
```

## Features Engineered

| Feature | Description |
|---|---|
| `request_count` | Total requests from IP |
| `error_rate` | % of 4xx/5xx responses |
| `avg_bytes` | Average payload size |
| `max_bytes` | Peak payload size |
| `post_ratio` | % of POST requests |
| `unique_endpoints` | Number of distinct endpoints hit |
| `req_per_minute` | Request rate (burstiness) |
