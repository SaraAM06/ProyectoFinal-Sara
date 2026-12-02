"""Silver: limpieza, deduplicado, normalización y cruce pedidos-clientes."""
from pyspark.sql import functions as F
from common import read, write


def run(spark):
    c = read(spark, "bronze_customers")
    seg = F.translate(F.upper(F.trim(F.col("segment"))), "ÁÉÍÓÚ", "AEIOU")
    email = F.lower(F.trim(F.col("email")))

    cust_silver = (c
        .filter(F.col("customer_id").isNotNull() & (F.trim("customer_id") != "")
                & F.col("age").between(18, 100))
        .dropDuplicates(["customer_id"])
        .select(F.trim("customer_id").alias("customer_id"), "full_name",
                F.when(email.contains("@"), email).otherwise("desconocido@sin-email.invalid").alias("email"),
                "city",
                F.when(seg == "VIP", "VIP").when(seg == "BASICO", "BASICO").otherwise("ESTANDAR").alias("segment"),
                F.col("age").cast("int").alias("age"),
                F.to_date("signup_date").alias("signup_date"),
                F.current_timestamp().alias("processed_at")))
    write(cust_silver, "silver_customers")

    o = read(spark, "bronze_orders_shipments")
    orders_clean = (o
        .filter(F.col("order_id").isNotNull() & (F.trim("order_id") != "")
                & F.col("customer_id").isNotNull() & (F.trim("customer_id") != "")
                & (F.col("quantity") > 0) & (F.col("unit_price") > 0))
        .dropDuplicates(["order_id"])
        .withColumn("actual_delivery_days", F.coalesce("actual_delivery_days", "promised_delivery_days"))
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("total_order_value",
                    F.round(F.col("gross_amount") + F.coalesce("shipping_cost", F.lit(0.0)), 2))
        .withColumn("delay_days", (F.col("actual_delivery_days") - F.col("promised_delivery_days")).cast("int"))
        .withColumn("is_on_time", F.col("delay_days") <= 0)
        .withColumn("delivery_status", F.upper(F.trim("delivery_status")))
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("promised_delivery_days", F.col("promised_delivery_days").cast("int"))
        .withColumn("actual_delivery_days", F.col("actual_delivery_days").cast("int"))
        .withColumn("processed_at", F.current_timestamp()))

    valid_customers = read(spark, "silver_customers").select("customer_id")
    orders_silver = (orders_clean.join(valid_customers, "customer_id", "inner")
        .select("order_id", "customer_id", "order_date", "product_category", "quantity",
                "unit_price", "shipping_cost", "gross_amount", "total_order_value", "carrier",
                "delivery_status", "promised_delivery_days", "actual_delivery_days",
                "delay_days", "is_on_time", "processed_at"))
    write(orders_silver, "silver_orders_shipments")

    print("Clientes en Silver :", read(spark, "silver_customers").count())
    print("Pedidos en Silver  :", read(spark, "silver_orders_shipments").count())
