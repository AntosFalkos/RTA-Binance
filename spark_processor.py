import os
import sys

# 1. Zmuszamy Sparka do używania Pythona z naszego (venv)
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 2. Mówimy Sparkowi i Windowsowi, gdzie leżą pliki Hadoop
current_dir = os.path.dirname(os.path.abspath(__file__))
hadoop_dir = os.path.join(current_dir, 'hadoop')
hadoop_bin_dir = os.path.join(hadoop_dir, 'bin')

os.environ['HADOOP_HOME'] = hadoop_dir
# TO JEST NOWA LINIJKA: Dodajemy folder bin do systemowego PATH
os.environ['PATH'] = hadoop_bin_dir + os.pathsep + os.environ.get('PATH', '')

# 3. Wymuszamy pobranie pakietów przy starcie Sparka
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 pyspark-shell'

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, FloatType, LongType

# Inicjalizacja Sparka
spark = SparkSession.builder \
    .appName("CryptoStreaming") \
    .master("local[*]") \
    .getOrCreate()

# Wyłączamy zbędne logi (Spark potrafi mocno spamować w terminalu)
spark.sparkContext.setLogLevel("WARN")

print("⏳ Łączenie z Kafką...")

# Czytanie danych z Kafki
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto_trades") \
    .option("startingOffsets", "earliest") \
    .load()

# Schemat naszych danych
schema = StructType() \
    .add("price", FloatType()) \
    .add("volume", FloatType()) \
    .add("timestamp", LongType())

# Parsowanie z JSONa i zamiana czasu
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
parsed_df = parsed_df.withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

# Obliczanie średniej ceny i sumy wolumenu co 1 minutę
agg_df = parsed_df \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(window(col("timestamp"), "1 minute")) \
    .agg({"price": "avg", "volume": "sum"}) \
    .select(col("window.start").alias("window_start"), 
            col("avg(price)").alias("avg_price"), 
            col("sum(volume)").alias("total_volume"))

# Funkcja wysyłająca dane do naszej bazy PostgreSQL
def write_to_postgres(df, epoch_id):
    print(f"📦 Próba zapisu paczki {epoch_id} do PostgreSQL...")
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/crypto_db") \
        .option("dbtable", "btc_metrics") \
        .option("user", "twoj_user") \
        .option("password", "twoje_haslo") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
    print(f"✅ Paczka {epoch_id} zapisana!")

print("🚀 Uruchamianie przetwarzania strumieniowego. Czekam na dane...")

# Start strumienia
query = agg_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .start()

query.awaitTermination()