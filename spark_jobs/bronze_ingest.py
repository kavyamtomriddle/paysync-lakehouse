from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Initialize Spark with Hudi configurations
spark = SparkSession.builder \
    .appName("PaySync_Bronze_Ingest") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .getOrCreate()

# Define the expected schema from the Kafka stream
schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True), # e.g., PENDING, SUCCESS, FAILED
    StructField("event_timestamp", TimestampType(), True)
])

# Read micro-batch from Kafka
raw_kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "earliest") \
    .load()

# Parse JSON payload
parsed_df = raw_kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Hudi Bronze configurations - Append Only
hudi_options = {
    "hoodie.table.name": "paysync_bronze",
    "hoodie.datasource.write.recordkey.field": "transaction_id",
    "hoodie.datasource.write.partitionpath.field": "", 
    "hoodie.datasource.write.precombine.field": "event_timestamp",
    "hoodie.datasource.write.operation": "insert",
    "hoodie.insert.shuffle.parallelism": "2",
    "hoodie.upsert.shuffle.parallelism": "2"
}

# Write to Bronze layer using AvailableNow trigger for Airflow orchestration
query = parsed_df.writeStream \
    .format("hudi") \
    .options(**hudi_options) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints/bronze") \
    .trigger(availableNow=True) \
    .start("/tmp/lakehouse/bronze")

query.awaitTermination()