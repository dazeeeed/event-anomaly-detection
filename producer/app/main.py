import json
import time
from datetime import datetime, timedelta
from event_producer import EventProducer
from kafka import KafkaProducer
import logging

# --- CONFIG ---
KAFKA_BROKER = 'kafka:29092'
KAFKA_TOPIC = 'user.behavior.clicks.v1'


if __name__ == "__main__":
    logger = logging.getLogger(__name__)
    logging.basicConfig(format="%(asctime)s %(levelname)s %(module)s:%(lineno)d %(message)s",
                        level=logging.INFO)
    
    try:
        producer_app = EventProducer(
            broker=KAFKA_BROKER, 
            topic=KAFKA_TOPIC
        )
        producer_app.run_simulation()
    except ConnectionError as ce:
        logger.critical(f"Application shutting down due to connection error: {ce}")
    except Exception as e:
        logger.exception(f"An unexpected error occurred: {e}")

    