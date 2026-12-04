"""Count the messages of the rejected topic by reason (needs kafka-python)."""
import json
import sys
from collections import Counter

from kafka import KafkaConsumer

consumer = KafkaConsumer(sys.argv[1], bootstrap_servers="127.0.0.1:9092", auto_offset_reset="earliest",
                         consumer_timeout_ms=5000)
counts = Counter(dict(m.headers)["reason"].decode() for m in consumer)
gaps = counts.pop("missing_hours", 0)
json.dump(counts, open(sys.argv[2], "w"))
print(dict(sorted(counts.items())), "gap records", gaps)
