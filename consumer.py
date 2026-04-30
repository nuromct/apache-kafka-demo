"""
Kafka Consumer — reads sensor readings from the 'sensor-data' topic.

Prints each message with its partition offset, sensor ID,
temperature, humidity, and timestamp.
"""

import json
import os
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "sensor-group")


def main():
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BROKER,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=GROUP_ID,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
    except NoBrokersAvailable:
        print(f"ERROR: Could not connect to Kafka broker at {BROKER}.")
        print("Make sure the broker is running: docker compose up -d")
        return

    print(f"Consuming from topic '{TOPIC}' (Ctrl+C to stop)...\n")
    print(f"{'Offset':<8} {'Sensor':<12} {'Temp (°C)':<12} {'Humidity (%)':<14} Timestamp")
    print("-" * 70)

    try:
        for message in consumer:
            data = message.value
            print(
                f"{message.offset:<8} "
                f"{data['sensor_id']:<12} "
                f"{data['temperature']:<12} "
                f"{data['humidity']:<14} "
                f"{data['timestamp']}"
            )
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
