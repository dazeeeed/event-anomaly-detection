import logging
from pyspark.sql import SparkSession
from specification.config import SparkConfig
from processing.anomaly_detector import AnomalyDetector

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def create_spark_session():
    """Initializes and configures the SparkSession for the cluster."""
    logger.info("Initializing Spark Session...")

    spark = SparkSession.builder \
        .appName(SparkConfig.APP_NAME) \
        .master(SparkConfig.SPARK_MASTER) \
        .config("spark.jars.packages", 
                # "org.apache.spark:spark-sql-kafka-0-10_2.12:4.0.1," + 
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1," + 
                "org.postgresql:postgresql:42.6.0"
                ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"Spark Session started with master: {SparkConfig.SPARK_MASTER}")
    return spark

def run_job():
    """Main function to run the Structured Streaming Job."""
    spark = create_spark_session()
    detector = AnomalyDetector(spark)
    
    # Read from Kafka
    stream_df = detector.read_stream()
    
    # Process and Detect Anomalies
    anomalies_df = detector.process_data(stream_df)
    
    # Start streaming queries (Console and JDBC)
    queries = detector.start_stream(anomalies_df)
    
    logger.info("Spark Structured Streaming job started. Waiting for termination...")
    
    # Wait for the queries to finish (indefinitely)
    for query in queries:
        query.awaitTermination()
        
    logger.info("Spark job shutting down.")

if __name__ == "__main__":
    try:
        run_job()
    except Exception as e:
        logger.error(f"FATAL ERROR during Spark job execution: {e}", exc_info=True)