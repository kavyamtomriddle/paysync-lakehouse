from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("PaySync_Silver_CDC") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .getOrCreate()

# Read incrementally from Bronze
bronze_df = spark.readStream \
    .format("hudi") \
    .load("/tmp/lakehouse/bronze")

# Clean data: Filter out null transaction IDs or negative amounts
clean_df = bronze_df.filter(col("transaction_id").isNotNull() & (col("amount") >= 0))

# Hudi Silver configurations - UPSERT mode
hudi_options = {
    "hoodie.table.name": "paysync_silver",
    "hoodie.datasource.write.recordkey.field": "transaction_id",
    "hoodie.datasource.write.precombine.field": "event_timestamp",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.cleaner.policy": "KEEP_LATEST_FILE_VERSIONS",
    "hoodie.cleaner.fileversions.retained": "3",
    "hoodie.upsert.shuffle.parallelism": "2"
}

# Write to Silver layer
query = clean_df.writeStream \
    .format("hudi") \
    .options(**hudi_options) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints/silver") \
    .trigger(availableNow=True) \
    .start("/tmp/lakehouse/silver")

query.awaitTermination()