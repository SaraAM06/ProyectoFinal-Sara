"""Las 4 preguntas de negocio en Spark SQL sobre Gold/Silver/Bronze."""
from common import register_views

Q = {
 "P1 - Top 5 ciudad+categoría por facturación y ticket medio": """
    SELECT city, product_category,
           ROUND(SUM(total_billed_amount), 2) AS facturacion,
           ROUND(SUM(total_billed_amount) / SUM(total_orders), 2) AS ticket_medio
    FROM gold_dm_sales_performance
    GROUP BY city, product_category
    ORDER BY facturacion DESC LIMIT 5""",
 "P2 - Transportista con peor % on-time (DELIVERED)": """
    SELECT carrier, SUM(total_shipments) AS envios,
           ROUND(SUM(sla_on_time_pct * total_shipments) / SUM(total_shipments), 2) AS pct_on_time,
           ROUND(SUM(avg_delay_days * total_shipments) / SUM(total_shipments), 2) AS retraso_medio
    FROM gold_dm_logistics_sla
    WHERE delivery_status = 'DELIVERED'
    GROUP BY carrier ORDER BY pct_on_time ASC""",
 "P3 - Clientes por segmento RFM y peso en el LTV": """
    SELECT rfm_tier, COUNT(*) AS clientes, ROUND(SUM(monetary_ltv), 2) AS ltv_total,
           ROUND(100 * SUM(monetary_ltv) / SUM(SUM(monetary_ltv)) OVER (), 2) AS pct_ltv
    FROM gold_dm_customer_360_rfm
    GROUP BY rfm_tier ORDER BY ltv_total DESC""",
 "P4 - % de pedidos descartados Bronze -> Silver": """
    SELECT b.n AS bronze, s.n AS silver, b.n - s.n AS descartados,
           ROUND(100 * (b.n - s.n) / b.n, 2) AS pct_descarte
    FROM (SELECT COUNT(*) n FROM bronze_orders_shipments) b,
         (SELECT COUNT(*) n FROM silver_orders_shipments) s""",
}


def run(spark):
    register_views(spark)
    for title, sql in Q.items():
        print(f"\n### {title}")
        spark.sql(sql).show(truncate=False)
