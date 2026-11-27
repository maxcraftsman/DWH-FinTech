import json
import urllib.request
import urllib.parse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("FinTechAntiFraudStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Схема JSON от Debezium (payload -> after)
record_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("client_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("mcc_code", StringType(), True),
    StructField("status", StringType(), True)
])

debezium_schema = StructType([
    StructField("payload", StructType([
        StructField("after", record_schema, True)
    ]), True)
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "dbserver1.public.transactions") \
    .option("startingOffsets", "earliest") \
    .load()

parsed_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), debezium_schema).alias("data")) \
    .select("data.payload.after.*") \
    .filter(col("transaction_id").isNotNull())

# Правило антифрода: транзакция > 100 000
fraud_alerts = parsed_df \
    .filter(col("amount") > 100000) \
    .select(
        col("transaction_id"),
        col("client_id"),
        col("amount"),
        col("currency"),
        lit("HIGH_AMOUNT_THRESHOLD").alias("fraud_reason")
    )

def write_to_clickhouse(batch_df, batch_id):
    rows = batch_df.collect()
    if rows:
        batch_df.show(truncate=False)
        payload = "\n".join([json.dumps(row.asDict()) for row in rows]).encode("utf-8")
        query_param = urllib.parse.quote("INSERT INTO analytics.fraud_alerts FORMAT JSONEachRow")
        url = f"http://clickhouse:8123/?user=admin&password=admin&query={query_param}"
        req = urllib.request.Request(url, data=payload, method="POST")
        with urllib.request.urlopen(req) as resp:
            resp.read()

query = fraud_alerts.writeStream \
    .foreachBatch(write_to_clickhouse) \
    .option("checkpointLocation", "/tmp/spark-checkpoint-v3") \
    .start()

query.awaitTermination()
