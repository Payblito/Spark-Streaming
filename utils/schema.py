# CSV -> JSON transformation for the transactions dataset.
#
# A CSV row read with csv.DictReader is a dict of strings:
#   {"transaction_id": "1", "user_id": "103", "amount": "171.07", ...}
# Before sending it to Kafka we give each field its real type, so the JSON
# message contains numbers (not strings) where it makes sense.

import json


def row_to_event(row):
    """Convert one CSV row (dict of strings) into a typed event (dict)."""
    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"],  # kept as text "YYYY-MM-DD HH:MM:SS"
    }


def event_to_json(event):
    """Serialize an event to the JSON string sent as the Kafka message value."""
    return json.dumps(event)
