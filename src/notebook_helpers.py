"""Utilidades para el notebook del caso práctico (Jupyter + clúster Spark en Docker).

Sustituyen lo que en Databricks venía "de serie":
  * display(df)      -> muestra un DataFrame de Spark como tabla
  * %%sql            -> celda de Spark SQL (equivale a %sql de Databricks)
  * %%scala define   -> define las case classes / reglas Scala (compila, no ejecuta lógica)
  * %%scala          -> ejecuta una celda Scala con spark-shell conectado al MISMO clúster
  * register_table() -> registra en el catálogo de la sesión una tabla Delta guardada por ruta
"""
import os
import re
import subprocess
import tempfile

from IPython import get_ipython
from IPython.core.magic import register_cell_magic
from IPython.display import display as _ipy_display


def display(obj, n: int = 100):
    """display() estilo Databricks: los DataFrames de Spark se muestran como tabla."""
    try:
        from pyspark.sql import DataFrame
        if isinstance(obj, DataFrame):
            return _ipy_display(obj.limit(n).toPandas())
    except ImportError:
        pass
    return _ipy_display(obj)


def register_table(spark, name: str, path: str, fmt: str = "delta"):
    """Registra como tabla externa unos datos guardados por ruta (equivale a saveAsTable con path)."""
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"CREATE TABLE {name} USING {fmt} LOCATION '{path}'")


# ----------------------------------------------------------------------------------------------
# %%sql
# ----------------------------------------------------------------------------------------------
def _statements(cell: str):
    for stmt in re.split(r";[ \t]*(?:\n|$)", cell):
        lines = [l for l in stmt.splitlines() if l.strip() and not l.strip().startswith("--")]
        if lines:
            yield stmt.strip()


@register_cell_magic
def sql(line, cell):
    spark = get_ipython().user_ns["spark"]
    for stmt in _statements(cell):
        df = spark.sql(stmt)
        if df.columns:
            display(df)


# ----------------------------------------------------------------------------------------------
# %%scala  (spark-shell contra el mismo clúster; el estado compartido son las tablas Delta por ruta)
# ----------------------------------------------------------------------------------------------
_PRELUDE = {"code": ""}

_NOISE = re.compile(
    r"^(scala> ?|Setting default log level|To adjust logging|Spark context|Spark session|Welcome to"
    r"|Using Scala|Type in expressions|Type :help|Loading |import |\s*$|\s*(____|/ __/|_\\ \\|/___/|/_/))"
    r"|WARN |Picked up JAVA_TOOL_OPTIONS|NativeCodeLoader"
)
_FAIL = re.compile(r"\.scala:\d+: error:|^\s*(?:org|java|scala)\.[\w.$]*(?:Exception|Error)", re.M)


def _spark_shell_cmd():
    cmd = [
        "spark-shell",
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--name", "scala_silver_datasets",
        "--total-executor-cores", "2",
        "--executor-memory", "512m",
        "--driver-java-options", "-Dfile.encoding=UTF-8 -Dsun.stdout.encoding=UTF-8",
        "--conf", f"spark.driver.host={os.getenv('SPARK_DRIVER_HOST', 'localhost')}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.executor.cores=1",
        "--conf", "spark.ui.showConsoleProgress=false",
        "--conf", "spark.sql.shuffle.partitions=8",
        "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    ]
    return cmd


def run_scala(*codes: str, timeout: int = 900) -> str:
    tmp = tempfile.mkdtemp(prefix="scala_")
    files = []
    for i, code in enumerate(codes):
        if not code.strip():
            continue
        p = os.path.join(tmp, f"part{i}.scala")
        with open(p, "w", encoding="utf-8") as f:
            f.write(code)
        files.append(p)
    # Cada bloque se carga por separado (:load): así Spark puede serializar las case classes.
    stdin = "".join(f":load {p}\n" for p in files) + ":quit\n"
    proc = subprocess.run(_spark_shell_cmd(), input=stdin, capture_output=True,
                          text=True, encoding="utf-8", errors="replace", timeout=timeout)
    raw = (proc.stdout + "\n" + proc.stderr).replace("\r", "\n")
    out = "\n".join(l for l in raw.splitlines() if not _NOISE.search(l))
    print(out)
    if _FAIL.search(raw) or proc.returncode not in (0, None):
        raise RuntimeError("La celda Scala ha fallado (revisa la salida de arriba).")
    return out


@register_cell_magic
def scala(line, cell):
    if line.strip() == "define":
        _PRELUDE["code"] = cell
        run_scala(cell)                    # compila las definiciones para detectar errores ya
    else:
        run_scala(_PRELUDE["code"], cell)
