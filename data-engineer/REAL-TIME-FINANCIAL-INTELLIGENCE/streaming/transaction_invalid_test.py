from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "transactions-invalid-test"

BASE = "hdfs://localhost:9000/financial-intelligence/million_run/invalid_test"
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
    .appName("FinancialIntelligence-Invalid-Event-Test")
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

    batch_df.select("raw_json").write.mode("errorifexists").text(
        f"{BASE}/bronze/batch_id={batch_id}"
    )
    valid.write.mode("errorifexists").parquet(
        f"{BASE}/silver/batch_id={batch_id}"
    )
    invalid.write.mode("errorifexists").parquet(
        f"{BASE}/quarantine/batch_id={batch_id}"
    )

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

print(f"Invalid-event test started. Topic: {KAFKA_TOPIC}")
print(f"Output base: {BASE}")
query.awaitTermination()
