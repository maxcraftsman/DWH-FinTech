"""Demo append-only CDC stream. At-least-once delivery; logical dedup at sink."""
import os
from functools import partial
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, timestamp_millis
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from clickhouse_sink import write_partition

def main():
    spark = SparkSession.builder.appName("FinTechAntiFraudStreaming").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fields = StructType([
        StructField("transaction_id", StringType()),
        StructField("client_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("currency", StringType()),
    ])
    schema = StructType([StructField("payload", StructType([
        StructField("after", fields), StructField("op", StringType()),
        StructField("ts_ms", LongType())
    ]))])
    stream = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "dbserver1.public.transactions")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "10000").load())
    events = (stream.select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.payload.after.*", "data.payload.op", "data.payload.ts_ms")
        .filter(col("op").isin("c", "r") & col("transaction_id").isNotNull() & col("ts_ms").isNotNull())
        .withColumn("event_time", timestamp_millis("ts_ms"))
        .filter(col("amount") > 100000)
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["transaction_id"])
        .select("transaction_id", "client_id", "amount", "currency",
                lit("HIGH_AMOUNT_THRESHOLD").alias("fraud_reason"), "event_time"))
    sink = partial(write_partition, password=os.environ["DEMO_DB_PASSWORD"])
    def write_batch(batch, batch_id):
        batch.foreachPartition(sink)
    (events.writeStream.foreachBatch(write_batch).outputMode("append")
        .option("checkpointLocation", "/checkpoints/antifraud-v4")
        .start().awaitTermination())

if __name__ == "__main__":
    main()
