import time
import json
import logging
import random
from datetime import datetime
from kafka import KafkaProducer
from data_generator import EventGenerator

logger = logging.getLogger(__name__)
# logging.basicConfig(format="%(asctime)s %(levelname)s %(module)s:%(lineno)d %(message)s",
#                     level=logging.INFO)

class EventProducer:
    """
    Handles all Kafka connectivity, connection logic, and the main simulation loop.
    """
    def __init__(self, broker: str, topic: str, num_users: int = 20):
        self.broker = broker
        self.topic = topic
        self.num_users = num_users
        self.producer = self._connect_kafka()
        self.generator = EventGenerator(num_users=self.num_users) 

    def _connect_kafka(self):
        """Attempts to connect to Kafka with retries."""
        max_retries = 10
        # The logic remains the same, but uses the logger
        for i in range(max_retries):
            try:
                logger.info(f"Attempting to connect to Kafka ({i+1}/{max_retries}) at {self.broker}...")
                producer = KafkaProducer(
                    bootstrap_servers=[self.broker],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8')
                )
                producer.bootstrap_connected()
                logger.info("Successfully connected to Kafka!")
                return producer
            except Exception as e:
                logger.warning(f"Failed to connect to Kafka. Waiting 5s. Error: {e}")
                time.sleep(5)
        
        # Raise an error if connection fails after all retries
        raise ConnectionError("Failed to connect to Kafka after multiple retries.")

    def run_simulation(self):
        """Generates events and sends them in a continuous loop."""
        logger.info(f"Starting simulation. Sending events to topic: {self.topic}")
        
        while True:
        # for i in range(10):
            # Generate event
            event = self.generator.create_user_event()
            
            # Send and flush
            self.producer.send(
                topic=self.topic, 
                value=event,
                key=event['user_id'].encode('utf-8')
            ).add_errback(self._on_send_error)
            
            # self.producer.flush() 
            
            logger.info(f"Sent event {event['event_name']}: User {event['user_id']} visited {event['page_visited']}")
            
            # Pause
            time.sleep(random.uniform(0.005, 0.02))
            # time.sleep(1)

    def _on_send_error(self, excp):
        """Callback for handling send errors asynchronously."""
        logger.error(f"Error sending message asynchronously: {excp}")