import json
import time
import random
from datetime import datetime, timedelta
from faker import Faker
from kafka import KafkaProducer

# --- CONFIG ---
KAFKA_BROKER = 'kafka:29092'
KAFKA_TOPIC = 'user.behavior.clicks.v1'

fake = Faker()

PAGES = {
    'home': 0.30,  # 30% szans
    'product_a': 0.20,
    'product_b': 0.20,
    'checkout': 0.10,
    'search': 0.15,
    'error': 0.05   # Error simulation (anomaly?)
}


def create_user_event():
    """Generate single, simulated user event."""
    
    # Simulate typical user
    user_id = fake.uuid4()
    ip_address = fake.ipv4()
    
    page = random.choices(list(PAGES.keys()), weights=PAGES.values(), k=1)[0]
    
    # At random if page is checkout create an anomaly
    if page == 'checkout' and random.random() < 0.02: # 2% chance
        device = 'bot'
    else:
        device = random.choice(['desktop', 'mobile', 'tablet'])

    event = {
        'timestamp': datetime.now().isoformat(),
        'user_id': user_id,
        'session_id': fake.uuid4(),
        'page_visited': page,
        'device_type': device,
        'ip_address': ip_address,
        'latency_ms': random.randint(50, 500)
    }
    
    return event


def run_producer():
    """Run kafka producer."""
    
    producer = None
    max_retries = 10
    
    # Try 10 times in 5 second interval to make sure kafka is ready
    for i in range(max_retries):
        try:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Trying to connect with Kafka ({i+1}/{max_retries})...")
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            producer.bootstrap_connected()
            print("Connected to Kafka!")
            break
        except Exception as e:
            print(f"Couldn't connect to Kafka. Waiting 5s. Error: {e}")
            time.sleep(5)
    
    if not producer:
        print("Couldn't connect with Kafka. Producer is turning off.")
        return


    for i in range(10):
        event = create_user_event()
        
        # Send event to topic
        print("Trying to send an event")
        producer.send(
            topic=KAFKA_TOPIC, 
            value=event,
            key=event['user_id'].encode('utf-8')
        )
        
        print(f"Event sent: User {event['user_id'][:4]} has visited {event['page_visited']}")
        
        # Event simulation
        # time.sleep(random.uniform(0.005, 0.02))
        time.sleep(1)

if __name__ == "__main__":
    run_producer()