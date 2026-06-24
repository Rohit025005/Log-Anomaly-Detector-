"""Kafka producer — reads logs.csv row by row and streams to Kafka topic."""
import os
import csv
import json
import time

from kafka import KafkaProducer
from kafka.errors import KafkaConnectionError

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC", "log-stream")
LOG_FILE     = "data/logs.csv"
DELAY_MS     = 0.05  # 50ms between messages


def produce():
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    except KafkaConnectionError:
        print(f"ERROR: No Kafka broker at {KAFKA_BROKER}. Is Docker running?")
        return

    count = 0
    with open(LOG_FILE, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            producer.send(KAFKA_TOPIC, value=row)
            count += 1
            time.sleep(DELAY_MS)

    producer.flush()
    producer.close()
    print(f"Produced {count} messages to topic '{KAFKA_TOPIC}'")


if __name__ == "__main__":
    produce()
