import json
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer # pyright: ignore[reportMissingModuleSource]

TOPIC = "campus-events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
)

# Start at 08:10:00 UTC so offsets past 300s cross 08:15:00 UTC
base_late = datetime.now(timezone.utc).replace(
    hour=8, minute=10, second=0, microsecond=0
)

# (studentId, eventType, department, offset_seconds)
test_events = [
    ("S601", "check-in", "Computer Science", 60),     # 08:11:00 UTC (on time)
    ("S602", "library-entry", "Mathematics", 180),    # 08:13:00 UTC
    ("S603", "check-in", "Physics", 360),             # 08:16:00 UTC (after 08:15)
    ("S604", "check-in", "Computer Science", 420),    # 08:17:00 UTC (after 08:15)
    ("S605", "check-in", "Mathematics", 90),          # 08:11:30 UTC (out-of-order)
]

try:
    for event_id, (student, event_type, dept, offset) in enumerate(test_events, 100):
        event_time = base_late + timedelta(seconds=offset)
        payload = {
            "eventId": event_id,
            "studentId": student,
            "eventType": event_type,
            "department": dept,
            "eventTime": event_time.isoformat(),
        }
        producer.send(TOPIC, value=payload)
        print("Sent test event:", payload)
        time.sleep(1)
    producer.flush()
finally:
    producer.close()