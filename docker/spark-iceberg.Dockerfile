FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    SPARK_DRIVER_MEMORY=2g \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN apt-get -qq update && \
    apt-get -qq install -y --no-install-recommends openjdk-17-jre-headless procps curl && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

RUN pip install --no-cache-dir "pyspark==3.5.3" "delta-spark==3.2.0" "pyarrow>=16.0.0" "pytest>=8.2.0"

# Pre-warm Delta Lake Maven JARs into image so container runs offline cleanly
RUN python3 -c "from pyspark.sql import SparkSession; from delta import configure_spark_with_delta_pip; b = SparkSession.builder.appName('warm').master('local[1]').config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension').config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').config('spark.ui.enabled','false'); s = configure_spark_with_delta_pip(b).getOrCreate(); s.stop(); print('Delta 3.2.0 JARs warmed OK')"

WORKDIR /workspace
COPY spark_jobs/ /workspace/spark_jobs/
