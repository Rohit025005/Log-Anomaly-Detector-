"""Kafka consumer — buffers log messages and runs anomaly detection per batch."""
import os
import json
import threading
import io
from datetime import datetime

import pandas as pd
from kafka import KafkaConsumer

from app.pipeline import run_pipeline
from app.detector import predict, train, get_anomaly_report
from app.database import save_run, save_anomalies

KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC", "log-stream")
BUFFER_SIZE   = int(os.getenv("BUFFER_SIZE", "100"))
MODEL_PATH    = "models/isolation_forest.pkl"


class LogStreamConsumer:
    def __init__(self):
        self._stop_flag = threading.Event()
        self._thread: threading.Thread | None = None
        self.messages_consumed = 0
        self.batches_processed = 0

    def _process_batch(self, buffer: list[dict]):
        """Run pipeline + detect on a batch of raw log dicts."""
        df = pd.DataFrame(buffer)
        df["timestamp"] = pd.to_datetime(df["timestamp"])

        # Write to temp CSV so run_pipeline can process it
        tmp = io.StringIO()
        df.to_csv(tmp, index=False)
        tmp.seek(0)

        # Use pipeline directly on the dataframe
        from app.pipeline import clean, feature_engineer
        cleaned = clean(df)
        if cleaned.empty:
            print("Batch skipped — no valid rows after cleaning.")
            return

        features = feature_engineer(cleaned)

        import os
        if not os.path.exists(MODEL_PATH):
            results = train(features)
        else:
            results = predict(features)

        report = get_anomaly_report(results)
        run_id = save_run(
            log_file=f"kafka-batch-{self.batches_processed + 1}",
            total_ips=len(results),
            anomalies_found=len(report),
        )
        if report:
            save_anomalies(run_id, report)

        self.batches_processed += 1
        print(f"Batch {self.batches_processed}: {len(report)} anomalies detected "
              f"(run_id={run_id}, {len(results)} IPs)")

    def _consume(self):
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="earliest",
            group_id="anomaly-detector",
        )

        buffer: list[dict] = []

        try:
            while not self._stop_flag.is_set():
                records = consumer.poll(timeout_ms=1000)
                for _, messages in records.items():
                    for msg in messages:
                        buffer.append(msg.value)
                        self.messages_consumed += 1

                        if len(buffer) >= BUFFER_SIZE:
                            self._process_batch(buffer)
                            buffer.clear()

            # Flush remaining messages on stop
            if buffer:
                print(f"Flushing remaining {len(buffer)} messages...")
                self._process_batch(buffer)

        finally:
            consumer.close()

    def start(self):
        self._stop_flag.clear()
        self._thread = threading.Thread(target=self._consume, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_flag.set()
        if self._thread:
            self._thread.join(timeout=5)

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def get_status(self) -> dict:
        return {
            "running": self.is_running,
            "messages_consumed": self.messages_consumed,
            "batches_processed": self.batches_processed,
        }
