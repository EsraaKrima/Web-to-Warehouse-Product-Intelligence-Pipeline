import os
import json
from confluent_kafka import Producer

config = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_API_KEY"],
    "sasl.password": os.environ["KAFKA_API_SECRET"],
}

producer = Producer(config)

event = {
    "message": "Hello from Python",
    "project": "Price Tracking Platform",
    "source": "cloud_test"
}

def delivery_report(error, message):
    if error:
        print(f"Delivery failed: {error}")
    else:
        print(
            f"Delivered to {message.topic()}, "
            f"partition {message.partition()}"
        )

producer.produce(
    topic="price_updates",
    value=json.dumps(event),
    callback=delivery_report
)

producer.flush(10)
