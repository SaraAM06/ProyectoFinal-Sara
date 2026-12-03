"""Configuración común: SparkSession contra el clúster y rutas del 'lakehouse' compartido."""
import os
from pyspark.sql import SparkSession

DATA = os.getenv("DATA_DIR", "/data")
LANDING = f"{DATA}/landing"          # antes: /Volumes/workspace/iberian_logistics_db/landing
CHECKPOINTS = f"{DATA}/checkpoints"  # antes: /Volumes/.../checkpoints
LAKE = f"{DATA}/lakehouse"           # antes: Unity Catalog workspace.iberian_logistics_db
EXPORT = f"{DATA}/export"            # para Power BI Desktop


def get_spark(app_name: str = "iberian_medallion") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # El driver corre en un contenedor: los workers deben poder conectar con él
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
        # Que cada aplicación no acapare todo el clúster
        .config("spark.cores.max", "2")
        .config("spark.executor.cores", "1")   # 2 cores en total => 2 executors (uno por worker)
        .config("spark.executor.memory", "512m")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def path(table: str) -> str:
    return f"{LAKE}/{table}"


def read(spark, table: str):
    return spark.read.format("delta").load(path(table))


def write(df, table: str):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(path(table)))


def register_views(spark):
    """Registra cada tabla Delta como vista temporal para poder usar Spark SQL por nombre."""
    if not os.path.isdir(LAKE):
        return
    for t in sorted(os.listdir(LAKE)):
        if os.path.isdir(path(t)) and os.path.isdir(f"{path(t)}/_delta_log"):
            read(spark, t).createOrReplaceTempView(t)
