from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

# Define the schema for the incoming JSON data from the Kafka topic
EVENT_SCHEMA = StructType([
    # 'timestamp' from Producer is ISO 8601 string, we load it as String first
    StructField("timestamp", StringType(), False), 
    StructField("event_name", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), True),
    StructField("page_visited", StringType(), False),
    StructField("device_type", StringType(), True),
    StructField("ip_address", StringType(), False),
    StructField("latency_ms", IntegerType(), True)
])

# Define the schema for the output (Anomaly table in Postgres)
ANOMALY_SCHEMA = StructType([
    StructField("user_id", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("ip_address", StringType(), False),
    StructField("anomaly_type", StringType(), False),
    StructField("detection_time", TimestampType(), False)
])