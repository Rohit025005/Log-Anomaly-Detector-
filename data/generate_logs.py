"""Generate sample Apache-style access logs for testing."""
import random
import csv
from datetime import datetime, timedelta

NORMAL_IPS = [f"192.168.1.{i}" for i in range(1, 40)]
ANOMALOUS_IPS = ["10.0.0.99", "172.16.0.5", "203.0.113.7"]

ENDPOINTS = ["/", "/login", "/api/data", "/api/users", "/static/css/main.css", "/favicon.ico"]
METHODS = ["GET", "POST"]
STATUS_CODES = [200, 200, 200, 200, 301, 404, 500]  # weighted toward 200

def random_timestamp(base: datetime, spread_hours=24):
    return base + timedelta(seconds=random.randint(0, spread_hours * 3600))

def generate_logs(output_path="data/logs.csv", num_normal=800, num_anomalous=50):
    base = datetime(2024, 6, 1, 0, 0, 0)
    rows = []

    # Normal traffic
    for _ in range(num_normal):
        ip = random.choice(NORMAL_IPS)
        ts = random_timestamp(base)
        method = random.choice(METHODS)
        endpoint = random.choice(ENDPOINTS)
        status = random.choice(STATUS_CODES)
        bytes_sent = random.randint(200, 5000)
        rows.append([ip, ts.strftime("%Y-%m-%d %H:%M:%S"), method, endpoint, status, bytes_sent])

    # Anomalous traffic: high request rate + high error rate + large bytes
    for ip in ANOMALOUS_IPS:
        for _ in range(num_anomalous // len(ANOMALOUS_IPS)):
            # Burst within short window
            ts = base + timedelta(seconds=random.randint(0, 300))
            method = random.choice(["GET", "POST"])
            endpoint = random.choice(["/login", "/api/users", "/admin"])
            status = random.choice([404, 500, 403, 200])
            bytes_sent = random.randint(8000, 50000)  # large payloads
            rows.append([ip, ts.strftime("%Y-%m-%d %H:%M:%S"), method, endpoint, status, bytes_sent])

    random.shuffle(rows)

    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["ip", "timestamp", "method", "endpoint", "status_code", "bytes_sent"])
        writer.writerows(rows)

    print(f"Generated {len(rows)} log entries → {output_path}")

if __name__ == "__main__":
    generate_logs()
