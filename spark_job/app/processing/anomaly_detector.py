from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import from_json, col, window, count, when, current_timestamp, lit, to_timestamp

from specification.schema import EVENT_SCHEMA
from specification.config import SparkConfig

class AnomalyDetector:
	"""
	Main class for running the Spark Structured Streaming job.
	"""
	def __init__(self, spark: SparkSession):
		self.spark = spark

	def read_stream(self) -> DataFrame:
		"""Reads data from the Kafka topic."""
		return (
			self.spark.readStream
			.format("kafka")
			.option("kafka.bootstrap.servers", SparkConfig.KAFKA_BROKERS)
			.option("subscribe", SparkConfig.KAFKA_TOPIC)
			.option("startingOffsets", "latest")
			.load()
		)

	def process_data(self, df: DataFrame):
		"""
		Parses JSON, cleans the data, and applies a basic anomaly detection logic.
		"""
		# Deserialize Kafka event json
		parsed_df = (
			df.select(col("value").cast("string"))
			.withColumn("data", from_json(col("value"), EVENT_SCHEMA))
			.select("data.*")
		)
		
		# Convert the ISO string timestamp to a proper TimestampType for windowing and drop
		# null event time records
		clean_df = parsed_df.withColumn(
			"event_time", 
			to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
		).filter(col("event_time").isNotNull())

		# Anomaly Detection
		# Filter for failed login events (simulated by event LOGIN_FAILURE)
		failed_logins = clean_df.filter(col("event_name") == "LOGIN_FAILURE")
		
		# Apply time windowing and grouping by user_id
		brute_force_counts = (
			failed_logins
			.withWatermark("event_time", SparkConfig.WINDOW_DURATION)
			.groupBy(
				window(col("event_time"), SparkConfig.WINDOW_DURATION),
				col("user_id"),
				col("ip_address")
			)
			.agg(count("*").alias("failure_count"))
		)
		
		# Identify users exceeding the threshold
		anomalies_df = brute_force_counts.filter(
			col("failure_count") >= SparkConfig.BRUTE_FORCE_THRESHOLD
		)

		# Format the output to match the ANOMALY_SCHEMA
		output_anomalies = anomalies_df.withColumn(
			"timestamp", col("window.end")
		).withColumn(
			"anomaly_type", lit("BruteForceLogin")
		).withColumn(
			"detection_time", current_timestamp()
		).select(
			col("user_id"),
			col("timestamp"),
			col("ip_address"),
			col("anomaly_type"),
			col("detection_time")
		)
		
		return output_anomalies

	def start_stream(self, processed_df: DataFrame):
		"""Starts the streaming query and writes anomalies to PostgreSQL."""
		
		# Console output for debugging
		query_console = processed_df.writeStream \
			.format("console") \
			.outputMode("update") \
			.trigger(processingTime="5 seconds") \
			.start()
			
		# JDBC Sink (PostgreSQL)
		query_jdbc = processed_df.writeStream \
			.foreachBatch(self.write_to_postgres) \
			.outputMode("update") \
			.option("checkpointLocation", SparkConfig.CHECKPOINT_LOCATION) \
			.start()
			
		return [query_console, query_jdbc]

	def write_to_postgres(self, df, epoch_id):
		"""Writes mini batch dataframes to the postgres sink."""
		
		if df.count() > 0:
			df.write \
				.format("jdbc") \
				.option("url", SparkConfig.POSTGRES_URL) \
				.option("dbtable", "anomalies") \
				.option("user", SparkConfig.POSTGRES_USER) \
				.option("password", SparkConfig.POSTGRES_PASSWORD) \
				.option("driver", "org.postgresql.Driver") \
				.mode("append") \
				.save()
			print(f"--- [Epoch {epoch_id}] Wrote {df.count()} anomalies to postgres DB ---")