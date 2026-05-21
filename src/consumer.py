#!/usr/bin/env python
"""PySpark Structured Streaming consumer for KafkaMed.

Reads patient records from Kafka, applies the trained scikit-learn pipeline in
micro-batches, and stores prediction documents in MongoDB.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from pymongo import MongoClient
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "heart-records")
KAFKA_PACKAGES = os.environ.get(
    "KAFKA_PACKAGES",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
)
KAFKA_JARS = os.environ.get("KAFKA_JARS")
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "5 seconds")
CHECKPOINT_LOCATION = os.environ.get("CHECKPOINT_LOCATION", "/tmp/kafkamed-checkpoints")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/?authSource=admin")
MONGO_DB = os.environ.get("MONGO_DB", "kafkamed")
MONGO_COLLECTION = os.environ.get("MONGO_COLLECTION", "predictions")
ARTIFACTS_DIR = Path(os.environ.get("ARTIFACTS_DIR", "artifacts"))

SCHEMA = StructType(
    [
        StructField("Age", DoubleType()),
        StructField("Sex", StringType()),
        StructField("ChestPainType", StringType()),
        StructField("RestingBP", DoubleType()),
        StructField("Cholesterol", DoubleType()),
        StructField("FastingBS", DoubleType()),
        StructField("RestingECG", StringType()),
        StructField("MaxHR", DoubleType()),
        StructField("ExerciseAngina", StringType()),
        StructField("Oldpeak", DoubleType()),
        StructField("ST_Slope", StringType()),
        StructField("HeartDisease", IntegerType()),
    ]
)

FEATURE_COLUMNS = [
    "Age",
    "Sex",
    "ChestPainType",
    "RestingBP",
    "Cholesterol",
    "FastingBS",
    "RestingECG",
    "MaxHR",
    "ExerciseAngina",
    "Oldpeak",
    "ST_Slope",
]

_preprocessor = None
_model = None


def _artifact_path(filename: str) -> Path:
    return ARTIFACTS_DIR / filename


def _load_artifacts() -> None:
    """Load sklearn artifacts once per Python worker process."""
    global _preprocessor, _model
    if _preprocessor is not None and _model is not None:
        return

    preprocessor_path = _artifact_path("preprocessor.joblib")
    model_path = _artifact_path("model.joblib")
    missing = [str(path) for path in (preprocessor_path, model_path) if not path.exists()]
    if missing:
        raise FileNotFoundError(f"Missing model artifact(s): {', '.join(missing)}")

    _preprocessor = joblib.load(preprocessor_path)
    _model = joblib.load(model_path)


def _to_builtin(value: Any) -> Any:
    """Convert pandas/numpy scalar values into MongoDB-friendly Python values."""
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def _clean_record(record: dict[str, Any]) -> dict[str, Any]:
    return {key: _to_builtin(value) for key, value in record.items()}


def _write_to_mongo(docs: list[dict[str, Any]]) -> None:
    if not docs:
        return

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        client[MONGO_DB][MONGO_COLLECTION].insert_many(docs)
    finally:
        client.close()


def build_prediction_documents(pdf: pd.DataFrame, epoch_id: int) -> list[dict[str, Any]]:
    """Run inference for a pandas micro-batch and return MongoDB documents."""
    if pdf.empty:
        return []

    _load_artifacts()

    features = pdf[FEATURE_COLUMNS]
    patient_records = [_clean_record(record) for record in pdf.to_dict(orient="records")]

    transformed = _preprocessor.transform(features)
    probabilities = _model.predict_proba(transformed)[:, 1]
    predictions = _model.predict(transformed)

    timestamp = datetime.now(timezone.utc)
    docs: list[dict[str, Any]] = []
    for index, patient in enumerate(patient_records):
        prediction = int(predictions[index])
        probability = float(probabilities[index])
        docs.append(
            {
                "patient_data": patient,
                "prediction": prediction,
                "probability": round(probability, 6),
                "timestamp": timestamp,
                "risk_status": "HIGH" if prediction == 1 else "LOW",
                "source": {"topic": KAFKA_TOPIC, "epoch_id": int(epoch_id)},
            }
        )
    return docs


def process_batch(batch_df: SparkDataFrame, epoch_id: int) -> None:
    """Process one Spark micro-batch received by foreachBatch."""
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.select(*FEATURE_COLUMNS, "HeartDisease").toPandas()
    docs = build_prediction_documents(pdf, epoch_id)
    _write_to_mongo(docs)
    print(f"[BATCH {epoch_id}] Inserted {len(docs)} predictions into MongoDB.", flush=True)


def build_spark_session() -> SparkSession:
    builder = (
        SparkSession.builder.appName("KafkaMed-Consumer")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.sql.shuffle.partitions", "2")
    )
    if KAFKA_JARS:
        builder = builder.config("spark.jars", KAFKA_JARS)
    else:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGES)
    return builder.getOrCreate()


def main() -> None:
    _load_artifacts()

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.select(from_json(col("value").cast("string"), SCHEMA).alias("data"))
        .select("data.*")
        .dropna(subset=FEATURE_COLUMNS)
    )

    query = (
        parsed.writeStream.foreachBatch(process_batch)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(
        f"[CONSUMER] Listening on Kafka topic '{KAFKA_TOPIC}' "
        f"from {KAFKA_BOOTSTRAP}.",
        flush=True,
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
