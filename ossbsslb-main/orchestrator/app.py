from flask import Flask, jsonify
from kafka import KafkaConsumer
import os
import json
import threading
import time
from prometheus_client import start_http_server, Gauge, Counter

# Environment variables
broker = os.getenv("KAFKA_BROKER", "kafka:9092")
topic = os.getenv("ALARM_TOPIC", "alarms")
metrics_port = int(os.getenv("METRICS_PORT", 8000))

# Prometheus metrics
active_alarms = Gauge("ossbss_active_alarms", "Number of active alarms")
handled_alarms_total = Counter("ossbss_handled_alarms_total", "Total handled alarms")

# Flask app
app = Flask(__name__)

@app.route("/status")
def status():
    return jsonify({
        "active_alarms": active_alarms._value.get(),
        "handled": handled_alarms_total._value.get()
    })

def consume_alarms():
    print(f"Connecting to Kafka broker at {broker}")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[broker],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="orchestrator-group",
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

    for message in consumer:
        alarm = message.value
        print(f"Received alarm: {alarm}")
        handled_alarms_total.inc()
        active_alarms.set(handled_alarms_total._value.get() % 10)  # mock activity
        time.sleep(1)

def main():
    start_http_server(metrics_port)
    threading.Thread(target=consume_alarms, daemon=True).start()
    app.run(host="0.0.0.0", port=metrics_port)

if __name__ == "__main__":
    main()
