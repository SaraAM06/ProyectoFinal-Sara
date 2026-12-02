"""Gold: 3 datamarts (ventas, SLA logístico, Customer 360 con RFM)."""
from pyspark.sql import functions as F
from common import read, write


def run(spark):
    cust_s = read(spark, "silver_customers")
    ord_s = read(spark, "silver_orders_shipments")
    enriched = ord_s.join(cust_s.drop("processed_at"), "customer_id", "inner")
    active = enriched.filter(F.col("delivery_status") != "CANCELLED")

    sales = (active.withColumn("year_month", F.date_format("order_date", "yyyy-MM"))
        .groupBy("year_month", "city", "segment", "product_category")
        .agg(F.countDistinct("order_id").alias("total_orders"),
             F.sum("quantity").alias("total_units_sold"),
             F.round(F.sum("gross_amount"), 2).alias("total_gross_revenue"),
             F.round(F.sum("total_order_value"), 2).alias("total_billed_amount"),
             F.round(F.avg("total_order_value"), 2).alias("avg_order_ticket")))
    write(sales, "gold_dm_sales_performance")

    sla = (enriched.groupBy("carrier", "city", "delivery_status")
        .agg(F.count("*").alias("total_shipments"),
             F.round(F.avg("promised_delivery_days"), 2).alias("avg_promised_days"),
             F.round(F.avg("actual_delivery_days"), 2).alias("avg_actual_days"),
             F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
             F.round(F.avg(F.when(F.col("is_on_time"), 1.0).otherwise(0.0)) * 100, 2).alias("sla_on_time_pct"),
             F.round(F.avg("shipping_cost"), 2).alias("avg_shipping_cost")))
    write(sla, "gold_dm_logistics_sla")

    ref_date = active.agg(F.max("order_date")).collect()[0][0]
    cust = (active.groupBy("customer_id", "full_name", "city", "segment", "age")
        .agg(F.countDistinct("order_id").alias("frequency_orders"),
             F.round(F.sum("total_order_value"), 2).alias("monetary_ltv"),
             F.round(F.avg("total_order_value"), 2).alias("avg_ticket"),
             F.max("order_date").alias("last_order_date"),
             F.round(F.avg(F.when(F.col("is_on_time"), 1.0).otherwise(0.0)) * 100, 2)
               .alias("customer_on_time_experience_pct"))
        .withColumn("recency_days", F.datediff(F.lit(ref_date), F.col("last_order_date"))))

    p75 = cust.approxQuantile("monetary_ltv", [0.75], 0.01)[0]
    p50 = cust.approxQuantile("monetary_ltv", [0.50], 0.01)[0]
    cust = cust.withColumn("rfm_tier",
        F.when((F.col("recency_days") <= 60) & (F.col("frequency_orders") >= 5)
               & (F.col("monetary_ltv") >= p75), "Champion")
         .when((F.col("frequency_orders") >= 4) & (F.col("monetary_ltv") >= p50), "Loyal High-Value")
         .when(F.col("recency_days") > 120, "At Risk / Churn")
         .otherwise("Regular"))
    write(cust, "gold_dm_customer_360_rfm")

    for t in ["gold_dm_sales_performance", "gold_dm_logistics_sla", "gold_dm_customer_360_rfm"]:
        print(t, read(spark, t).count())
