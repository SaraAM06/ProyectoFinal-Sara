"""Auditoría de calidad sobre Bronze."""
from pyspark.sql import functions as F
from common import read


def run(spark):
    bc, bo = read(spark, "bronze_customers"), read(spark, "bronze_orders_shipments")

    def dups(df, key):
        return (df.filter(F.col(key).isNotNull()).groupBy(key).count().filter("count > 1")
                  .agg(F.sum(F.col("count") - 1)).collect()[0][0] or 0)

    print("=== bronze_customers ===")
    print("Total filas            :", bc.count())
    print("customer_id nulo/vacío :", bc.filter(F.col("customer_id").isNull() | (F.trim("customer_id") == "")).count())
    print("Edad fuera de [18,100] :", bc.filter(F.col("age").isNull() | ~F.col("age").between(18, 100)).count())
    print("Email sin @            :", bc.filter(F.col("email").isNull() | ~F.col("email").contains("@")).count())
    print("Filas duplicadas       :", dups(bc, "customer_id"))

    print("=== bronze_orders_shipments ===")
    print("Total filas              :", bo.count())
    print("order_id nulo            :", bo.filter(F.col("order_id").isNull()).count())
    print("customer_id nulo         :", bo.filter(F.col("customer_id").isNull()).count())
    print("quantity <= 0            :", bo.filter(F.col("quantity") <= 0).count())
    print("unit_price <= 0          :", bo.filter(F.col("unit_price") <= 0).count())
    print("actual_delivery_days nulo:", bo.filter(F.col("actual_delivery_days").isNull()).count())
    print("Filas duplicadas         :", dups(bo, "order_id"))
