from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, col

spark = SparkSession.builder \
    .appName("PaySync_Gold_Aggregate") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .getOrCreate()

# Read the latest snapshot from Silver (Batch read)
silver_df = spark.read.format("hudi").load("/tmp/lakehouse/silver")

# Aggregate: Total volume and count by Merchant and Status
gold_df = silver_df.groupBy("merchant_id", "status") \
    .agg(
        count("transaction_id").alias("transaction_count"),
        sum("amount").alias("total_volume")
    )

# Create a composite key for upserting the aggregations
gold_df = gold_df.withColumn("agg_id", col("merchant_id")) # Simplified for this specific aggregation

# Hudi Gold configurations - Overwrite or Upsert
hudi_options = {
    "hoodie.table.name": "paysync_gold",
    "hoodie.datasource.write.recordkey.field": "agg_id",
    "hoodie.datasource.write.precombine.field": "transaction_count", # Using count as a basic precombine metric
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.upsert.shuffle.parallelism": "2"
}

# Write batch to Gold
gold_df.write \
    .format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save("/tmp/lakehouse/gold")