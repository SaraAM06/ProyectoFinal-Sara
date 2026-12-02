"""Bronze: ingesta incremental con Structured Streaming (trigger availableNow)."""
from pyspark.sql import functions as F
from pyspark.sql.types import *
from common import LANDING, CHECKPOINTS, path

schema_customers = StructType([
    StructField("customer_id", StringType(), True), StructField("full_name", StringType(), True),
    StructField("email", StringType(), True), StructField("city", StringType(), True),
    StructField("segment", StringType(), True), StructField("age", LongType(), True),
    StructField("signup_date", StringType(), True)])

schema_orders = StructType([
    StructField("order_id", StringType(), True), StructField("customer_id", StringType(), True),
    StructField("order_date", StringType(), True), StructField("product_category", StringType(), True),
    StructField("quantity", LongType(), True), StructField("unit_price", DoubleType(), True),
    StructField("shipping_cost", DoubleType(), True), StructField("carrier", StringType(), True),
    StructField("delivery_status", StringType(), True),
    StructField("promised_delivery_days", LongType(), True),
    StructField("actual_delivery_days", LongType(), True)])


def ingest_stream(spark, pattern, schema, table, chk):
    df = (spark.readStream.schema(schema)
          .option("maxFilesPerTrigger", 1)
          .json(f"{LANDING}/{pattern}")
          .withColumn("_ingestion_timestamp", F.current_timestamp())
          .withColumn("_source_file", F.col("_metadata.file_path")))
    q = (df.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation", f"{CHECKPOINTS}/{chk}")
         .trigger(availableNow=True)
         .start(path(table)))
    q.awaitTermination()


def run(spark):
    ingest_stream(spark, "raw_customers*.json", schema_customers, "bronze_customers", "chk_customers")
    ingest_stream(spark, "raw_orders_shipments*.json", schema_orders, "bronze_orders_shipments", "chk_orders")
    for t in ["bronze_customers", "bronze_orders_shipments"]:
        print(t, spark.read.format("delta").load(path(t)).count())
