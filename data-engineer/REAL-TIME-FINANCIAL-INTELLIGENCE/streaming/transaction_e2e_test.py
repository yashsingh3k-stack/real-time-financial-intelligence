from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "transactions-e2e-test"

BASE = "hdfs://localhost:9000/financial-intelligence/million_run/e2e_test"
CHECKPOINT = f"{BASE}/checkpoint"

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("city", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("device_id", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("FinancialIntelligence-E2E-Test")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .load()
)

parsed = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS raw_json")
    .withColumn("data", from_json(col("raw_json"), schema))
    .select("raw_json", "data.*")
    .withColumn("event_timestamp", to_timestamp(col("event_time")))
    .withColumn("processed_at", current_timestamp())
)

valid_condition = (
    col("event_id").isNotNull()
    & (col("event_id") != "")
    & col("transaction_id").isNotNull()
    & (col("transaction_id") != "")
    & col("customer_id").isNotNull()
    & (col("customer_id") != "")
    & col("event_timestamp").isNotNull()
    & col("amount").isNotNull()
    & (col("amount") > 0)
    & (col("currency") == "INR")
    & col("transaction_type").isin("purchase", "refund")
)

def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Batch {batch_id}: no records")
        return

    valid = batch_df.filter(valid_condition)
    invalid = batch_df.filter(~valid_condition | col("event_id").isNull())

    # Each batch has its own destination. Never overwrite an existing batch.
    valid_path = f"{BASE}/silver/batch_id={batch_id}"
    invalid_path = f"{BASE}/quarantine/batch_id={batch_id}"
    bronze_path = f"{BASE}/bronze/batch_id={batch_id}"

    batch_df.select("raw_json").write.mode("errorifexists").text(bronze_path)

    valid.write.mode("errorifexists").parquet(valid_path)

    invalid.write.mode("errorifexists").parquet(invalid_path)

    print(
        f"Batch {batch_id}: input={batch_df.count()}, "
        f"valid={valid.count()}, invalid={invalid.count()}"
    )

query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="5 seconds")
    .start()
)

print(f"Streaming test started. Topic: {KAFKA_TOPIC}")
print(f"Test output base: {BASE}")
query.awaitTermination()
