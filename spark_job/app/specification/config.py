import os

class SparkConfig:
    """Central configuration for the Spark Structured Streaming job."""
    
    # --- SPARK CONFIG ---
    SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    APP_NAME = "EventAnomalyDetection"
    CHECKPOINT_LOCATION = "/tmp/spark/checkpoints/anomaly_stream"
    
    # --- KAFKA CONFIG ---
    KAFKA_BROKERS = os.environ.get("KAFKA_BROKER", "kafka:29092")
    KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "user.behavior.clicks.v1")
    
    # --- POSTGRES CONFIG (SINK) ---
    POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
    POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
    POSTGRES_DB = os.environ.get("POSTGRES_DB", "clickstream_db")
    POSTGRES_USER = os.environ.get("POSTGRES_USER", "user")
    POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "password")
    POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    
    # --- ANOMALY DETECTION PARAMETERS ---
    # The time window for aggregation (failed logins per user)
    WINDOW_DURATION = "1 minute" 
    
    # Threshold for the Brute-Force Anomaly (5 failed events in 1 minute)
    BRUTE_FORCE_THRESHOLD = 5