FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    SPARK_DRIVER_MEMORY=2g \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN apt-get -qq update && \
    apt-get -qq install -y --no-install-recommends openjdk-17-jre-headless procps curl && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

RUN pip install --no-cache-dir "pyspark==3.5.3" "pyarrow>=16.0.0" "pytest>=8.2.0"

WORKDIR /workspace
COPY spark_jobs/ /workspace/spark_jobs/
