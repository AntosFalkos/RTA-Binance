import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, FloatType, LongType

# 1. Production Logging Setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

# 2. Environment Variables Configuration (Crucial for Docker/CI/CD)
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "crypto_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"

# 3. Local Windows Development Hack (Ignored in Linux/Docker environments)
if os.name == 'nt':
    current_dir = os.path.dirname(os.path.abspath(__file__))
    hadoop_dir = os.path.join(current_dir, '..', 'hadoop')
    os.environ['HADOOP_HOME'] = hadoop_dir
    os.environ['PATH'] += os.pathsep + os.path.join(hadoop_dir, 'bin')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 4. Spark Initialization with required packages
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 pyspark-shell'

spark = SparkSession.builder \
    .appName("CryptoStreamingPipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

logger.info(f"Connecting to Kafka at {KAFKA_BROKER}...")

# 5. Kafka Source Configuration
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "crypto_trades") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType() \
    .add("price", FloatType()) \
    .add("volume", FloatType()) \
    .add("timestamp", LongType())

# 6. Transformations and Windowing
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
parsed_df = parsed_df.withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

agg_df = parsed_df \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(window(col("timestamp"), "1 minute")) \
    .agg({"price": "avg", "volume": "sum"}) \
    .select(
        col("window.start").alias("window_start"), 
        col("avg(price)").alias("avg_price"), 
        col("sum(volume)").alias("total_volume")
    )

# 7. PostgreSQL Sink Logic
def write_to_postgres(batch_df, batch_id):
    logger.info(f"Persisting micro-batch {batch_id} to PostgreSQL...")
    try:
        batch_df.write \
            .format("jdbc") \
            .option("url", DB_URL) \
            .option("dbtable", "btc_metrics") \
            .option("user", DB_USER) \
            .option("password", DB_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        logger.info(f"Micro-batch {batch_id} successfully persisted.")
    except Exception as e:
        logger.error(f"Failed to persist micro-batch {batch_id}: {e}")
        raise

logger.info("Initializing stream processing...")

# 8. Checkpointing (Fault Tolerance Guarantee)
checkpoint_dir = os.path.join(os.path.dirname(__file__), '..', 'checkpoints')

query = agg_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    logger.info("Stream processing gracefully stopped.")
finally:
    spark.stop()