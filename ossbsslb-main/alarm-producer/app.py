import os
import time
from kafka import KafkaProducer
import json

broker = os.getenv("KAFKA_BROKER", "kafka:9092")
topic = os.getenv("TOPIC", "alarms")

producer = KafkaProducer(
    bootstrap_servers=[broker],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print(f"Alarm producer started — sending alarms to {topic} via {broker}")

i = 0
while True:
    alarm = {
        "alarm_id": f"alarm-{i}",
        "severity": "CRITICAL" if i % 5 == 0 else "MINOR",
        "description": f"Simulated alarm {i}"
    }
    producer.send(topic, alarm)
    print(f"Sent: {alarm}")
    i += 1
    time.sleep(5)
