import logging
import sys
import os
import time
import json
import datetime
from kafka import KafkaConsumer

# Colorful logger (test)
class HaliceLogger(logging.Formatter):
    grey = "\x1b[38;21m"
    green = "\x1b[32;21m"
    yellow = "\x1b[33;21m"
    red = "\x1b[31;21m"
    bold_red = "\x1b[31;1m"
    reset = "\x1b[0m"

    def format(self, record):
        if record.levelno == logging.DEBUG:
            color = self.grey
        elif record.levelno == logging.INFO:
            color = self.green
        elif record.levelno == logging.WARNING:
            color = self.yellow
        elif record.levelno == logging.ERROR:
            color = self.red
        elif record.levelno == logging.CRITICAL:
            color = self.bold_red
        else:
            color = self.grey
        
        record.levelprefix = f"{color}{record.levelname}:{self.reset}"
        return super().format(record)

logger = logging.getLogger("python-consumer")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(HaliceLogger("%(levelprefix)s %(message)s"))
logger.addHandler(handler)

def main():
    bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    group_id = os.environ.get('GROUP_ID', 'python-listener')

    logger.info(f"Connecting to Kafka at {bootstrap_servers} with group {group_id}...")

    # Retry loop for Kafka availability
    while True:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                auto_offset_reset='earliest',
                metadata_max_age_ms=5000,
                value_deserializer=lambda x: x,  # Keep as bytes or decode if known
            )
            logger.info("Connected to Kafka!")
            #consumer.subscribe(["test-topic-2", "test-topic-87"]) # Subscribe to all topics
            consumer.subscribe(pattern='cdc-topic.*') # Subscribe to all topics
            break
        except Exception as e:
            logger.error(f"Waiting for Kafka... {e}")
            time.sleep(5)

    logger.info("Listening for messages...")
    for message in consumer:
        try:
            # Attempt to decode key and value
            key = message.key.decode('utf-8') if message.key else None
            val = message.value.decode('utf-8') if message.value else str(message.value)
            logger.info(f"[Python-Listener] Topic: {message.topic}, Key: {key}, Value: {val[:200]}...")

            # Save key and value to files
            timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S%f")
            os.makedirs("output", exist_ok=True)
            
            with open(f"output/{timestamp}_key.json", "w") as f:
                f.write(key if key is not None else "")
            
            with open(f"output/{timestamp}_value.json", "w") as f:
                f.write(val if val is not None else "")
        except Exception as e:
            logger.error(f"[Python-Listener] Error decoding message from {message.topic}: {e}")

if __name__ == "__main__":
    main()
