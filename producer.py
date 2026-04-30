"""
Kafka Producer — simulates IoT sensor readings.

Sends temperature and humidity data from three virtual sensors
to the 'sensor-data' topic every second.
"""

import json
import time
import random
import os
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")
SENSORS = ["sensor-01", "sensor-02", "sensor-03"]


def wait_for_kafka(broker: str, retries: int = 10, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=broker,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"Connected to Kafka broker at {broker}")
            return producer
        except NoBrokersAvailable:
            print(f"Broker not ready. Attempt {attempt}/{retries} — retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka broker at {broker} after {retries} attempts.")


def main():
    producer = wait_for_kafka(BROKER)
    print(f"Producing messages to topic '{TOPIC}' (Ctrl+C to stop)...\n")

    try:
        while True:
            message = {
                "sensor_id": random.choice(SENSORS),
                "temperature": round(random.uniform(20.0, 35.0), 2),
                "humidity": round(random.uniform(40.0, 80.0), 2),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            producer.send(TOPIC, value=message)
            producer.flush()
            print(f"[SENT] {message}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
