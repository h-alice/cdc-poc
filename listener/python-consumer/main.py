import os
import time
import json
from kafka import KafkaConsumer

def main():
    bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    group_id = os.environ.get('GROUP_ID', 'python-listener')

    print(f"Connecting to Kafka at {bootstrap_servers} with group {group_id}...")

    # Retry loop for Kafka availability
    while True:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                auto_offset_reset='earliest',
                value_deserializer=lambda x: x  # Keep as bytes or decode if known
            )
            print("Connected to Kafka!")
            #consumer.subscribe(["test-topic-2", "test-topic-87"]) # Subscribe to all topics
            consumer.subscribe(pattern='test-topic-87.*') # Subscribe to all topics
            break
        except Exception as e:
            print(f"Waiting for Kafka... {e}")
            time.sleep(5)

    print("Listening for messages...")
    for message in consumer:
        try:
            # Attempt to decode key and value
            key = message.key.decode('utf-8') if message.key else None
            val = message.value.decode('utf-8') if message.value else str(message.value)
            print(f"[Python-Listener] Topic: {message.topic}, Key: {key}, Value: {val[:200]}...")
        except Exception as e:
            print(f"[Python-Listener] Error decoding message from {message.topic}: {e}")

if __name__ == "__main__":
    main()
