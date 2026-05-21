FROM python:3.11-slim-bookworm

# Java 17 is required by PySpark.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY docker/spark-consumer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Warm Spark's Ivy cache so runtime startup does not spam dependency downloads.
RUN python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.master('local[1]').appName('kafkamed-kafka-cache').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0').getOrCreate(); spark.stop()"

COPY src/consumer.py .

CMD ["python", "consumer.py"]
