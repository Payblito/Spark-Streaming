# Kafka producer: replays data/transactions.csv into the "transactions" topic,
# one JSON message per row, to simulate a live stream of transactions.
#
# Runs on your PC (not in Docker), so it uses the EXTERNAL listener localhost:9092.
#
#   pip install kafka-python
#   python kafka/producer.py

import csv
import os
import sys
import time

from kafka import KafkaProducer

# Make the project root importable to reuse utils/schema.py
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(PROJECT_ROOT)
from utils.schema import row_to_event, event_to_json  # noqa: E402

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
CSV_PATH = os.path.join(PROJECT_ROOT, "data", "transactions.csv")
DELAY_SECONDS = 0.50  # pause between two messages, to watch them arrive one by one


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # Kafka only transports bytes: we encode key and value ourselves
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
    )

    with open(CSV_PATH, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            event = row_to_event(row)
            message = event_to_json(event)
            # The key (user_id) decides the partition: same user -> same partition
            producer.send(TOPIC, key=event["user_id"], value=message)
            print(f"Sent: {message}")
            time.sleep(DELAY_SECONDS)

    # Make sure every buffered message is really sent before exiting
    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
