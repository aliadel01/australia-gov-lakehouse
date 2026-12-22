# Test runner: Python + Java + Spark. bookworm still ships openjdk-17.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Set these to the versions your job uses in production
ARG PYSPARK_VERSION=3.5.3
ARG DELTA_VERSION=3.3.2

RUN pip install --no-cache-dir \
    "pyspark==${PYSPARK_VERSION}" "delta-spark==${DELTA_VERSION}" \
    testcontainers==4.15.0 boto3==1.45.5 requests==2.34.2 pytest==9.2.0

ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1
# Jars Spark needs for Delta and s3a (Spark 3.5 = Scala 2.12, Hadoop 3.3.4)
ENV PYSPARK_SUBMIT_ARGS="--packages io.delta:delta-spark_2.12:${DELTA_VERSION},org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.sql.shuffle.partitions=1 pyspark-shell"

WORKDIR /app