"""OPTIMIZE + ZORDER sobre Gold (Delta Lake open source >= 2.0 lo soporta) y export CSV para Power BI."""
import os
from common import path, read, EXPORT

ZORDER = {
    "gold_dm_sales_performance": "city, product_category",
    "gold_dm_logistics_sla": "carrier, city",
    "gold_dm_customer_360_rfm": "rfm_tier, city",
}


def run(spark):
    for table, cols in ZORDER.items():
        spark.sql(f"OPTIMIZE delta.`{path(table)}` ZORDER BY ({cols})")
        print("OPTIMIZE OK:", table)

    # Power BI Desktop no lee Delta local directamente: exportamos CSV (tablas Gold pequeñas)
    os.makedirs(EXPORT, exist_ok=True)
    for table in ZORDER:
        read(spark, table).toPandas().to_csv(f"{EXPORT}/{table}.csv", index=False, encoding="utf-8-sig")
    print("CSV exportados en", EXPORT)
