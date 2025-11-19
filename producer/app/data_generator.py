import random
from datetime import datetime
from faker import Faker

# --- CONSTANTS ---
fake = Faker()

class EventGenerator:
	"""
	Class responsible for generating random, structured event data.
	"""
	
	def __init__(self, num_users: int = 50):
		"""Initializes the fixed pool of unique User IDs."""
		self.USERS = [fake.uuid4() for _ in range(num_users)]
		self.PAGES = {
			'home': 0.30, 
			'product_a': 0.20,
			'product_b': 0.20,
			'checkout': 0.10,
			'search': 0.15,
			'error': 0.05
		}
		self.DEVICE_LIST = ['desktop', 'mobile', 'tablet']
	
	def create_user_event(self):
		"""Generates a single, simulated user event dictionary."""
		
		user_id = random.choice(self.USERS)
		ip_address = fake.ipv4()

		if random.random() < 0.85:
			event_name = 'PAGE_VIEW'
				   
			# Choice of page based on weight
			page = random.choices(list(self.PAGES.keys()), weights=self.PAGES.values(), k=1)[0]
		else:
			event_name = 'LOGIN_FAILURE'
			page = 'login_attempt'

		# Simulate anomaly trigger with chance less than 2%
		device = random.choice(self.DEVICE_LIST) if random.random() > 0.02 else "bot"

		event = {
			'timestamp': datetime.now().isoformat(),
			'event_name': event_name,
			'user_id': user_id,
			'session_id': fake.uuid4(),
			'page_visited': page,
			'device_type': device,
			'ip_address': ip_address,
			'latency_ms': random.randint(50, 500)
		}
		
		return event