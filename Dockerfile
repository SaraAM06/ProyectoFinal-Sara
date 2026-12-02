FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/*

# Misma versión de Python en master, workers y driver (obligatorio en PySpark)
RUN pip install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 pandas jupyterlab

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${PATH}:${SPARK_HOME}/bin"
ENV PYSPARK_PYTHON=python3
ENV PYTHONPATH=/app/src

# Jars de Delta Lake dentro de la imagen: todos los nodos los tienen, sin descargas en runtime
RUN curl -fsSL -o ${SPARK_HOME}/jars/delta-spark_2.12-3.2.1.jar \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
 && curl -fsSL -o ${SPARK_HOME}/jars/delta-storage-3.2.1.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar

WORKDIR /app
