import os
import time
import random
import string
import logging
from datetime import datetime
from google.cloud import pubsub_v1

# ---------------------------------------------------
# Environment variables
# ---------------------------------------------------
PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("PUBSUB_TOPIC")
PUBLISH_INTERVAL = float(os.getenv("PUBLISH_INTERVAL", "1"))

if not PROJECT_ID or not TOPIC_ID:
    raise RuntimeError("GCP_PROJECT_ID and PUBSUB_TOPIC must be set")

TOPIC_PATH = f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"

# ---------------------------------------------------
# Logging
# ---------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("pubsub-data-generator")

# ---------------------------------------------------
# Pub/Sub client
# ---------------------------------------------------
publisher = pubsub_v1.PublisherClient()

# ---------------------------------------------------
# Helpers
# ---------------------------------------------------
def random_string(length=5):
    return "".join(random.choices(string.ascii_uppercase, k=length))

def generate_record():
    record = [
        str(random.randint(1000, 9999)),                   # id
        str(round(random.uniform(0.1, 9.9), 2)),            # factor
        random_string(3),                                   # code
        datetime.utcnow().isoformat(),                      # time
        random_string(6),                                   # name
    ]
    return ",".join(record)

# ---------------------------------------------------
# Streaming loop
# ---------------------------------------------------
def stream_data():
    logger.info(f"Publishing to {TOPIC_PATH}")

    try:
        while True:
            message = generate_record()
            future = publisher.publish(
                TOPIC_PATH,
                message.encode("utf-8")
            )
            message_id = future.result()

            logger.info(f"Published {message_id} | {message}")
            time.sleep(PUBLISH_INTERVAL)

    except KeyboardInterrupt:
        logger.info("Shutting down publisher...")

    except Exception as e:
        logger.error(f"Publishing failed: {e}")

# ---------------------------------------------------
# Entry point
# ---------------------------------------------------
if __name__ == "__main__":
    stream_data()
