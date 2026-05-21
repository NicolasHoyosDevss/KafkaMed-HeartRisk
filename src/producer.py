#!/usr/bin/env python
"""Kafka producer for KafkaMed patient records."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


def env_default(name: str, fallback: str) -> str:
    return os.environ.get(name, fallback)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read a patient CSV and send each row as JSON to Kafka."
    )
    parser.add_argument(
        "--csv-path",
        default=env_default("CSV_PATH", "data/raw/heart.csv"),
        help="Input CSV path.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=env_default("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka broker(s), for example localhost:9092.",
    )
    parser.add_argument(
        "--topic",
        default=env_default("KAFKA_TOPIC", "heart-records"),
        help="Destination Kafka topic.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=float(env_default("PRODUCER_INTERVAL_SECONDS", "1.0")),
        help="Delay between messages to simulate streaming.",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=(int(os.environ["MAX_MESSAGES"]) if os.environ.get("MAX_MESSAGES") else None),
        help="Maximum rows to send. By default sends the full CSV.",
    )
    parser.add_argument(
        "--connect-retries",
        type=int,
        default=int(env_default("KAFKA_CONNECT_RETRIES", "20")),
        help="Connection attempts before failing.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the JSON records without sending them to Kafka.",
    )
    return parser.parse_args()


def sanitize_value(value: Any) -> Any:
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        try:
            return value.item()
        except (ValueError, TypeError):
            pass
    return value


def row_to_record(row: pd.Series) -> dict[str, Any]:
    return {column: sanitize_value(value) for column, value in row.to_dict().items()}


def load_csv(csv_path: Path) -> pd.DataFrame:
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    df = pd.read_csv(csv_path)
    if df.empty:
        raise ValueError(f"CSV is empty: {csv_path}")
    return df


def create_producer(bootstrap_servers: str, retries: int) -> KafkaProducer:
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                client_id="kafkamed-producer",
                api_version_auto_timeout_ms=5000,
            )
        except NoBrokersAvailable as exc:
            last_error = exc
            print(f"[WAIT] Kafka is not ready yet ({attempt}/{retries})...", flush=True)
            time.sleep(2)
    raise RuntimeError(f"Could not connect to Kafka at {bootstrap_servers}") from last_error


def send_records(
    df: pd.DataFrame,
    topic: str,
    interval_seconds: float,
    max_messages: int | None,
    producer: KafkaProducer | None,
    dry_run: bool,
) -> None:
    total = len(df) if max_messages is None else min(max_messages, len(df))

    for sent, (_, row) in enumerate(df.head(total).iterrows(), start=1):
        record = row_to_record(row)

        if dry_run:
            print(f"[DRY-RUN] {sent}/{total}: {json.dumps(record, ensure_ascii=False)}")
        else:
            assert producer is not None
            future = producer.send(topic, value=record)
            try:
                metadata = future.get(timeout=10)
            except KafkaError as exc:
                raise RuntimeError(f"Error sending message #{sent} to Kafka: {exc}") from exc

            print(
                f"[SENT] {sent}/{total} -> topic={metadata.topic}, "
                f"partition={metadata.partition}, offset={metadata.offset}",
                flush=True,
            )

        if interval_seconds > 0:
            time.sleep(interval_seconds)


def main() -> int:
    args = parse_args()
    producer: KafkaProducer | None = None

    try:
        df = load_csv(Path(args.csv_path))
        if not args.dry_run:
            producer = create_producer(args.bootstrap_servers, args.connect_retries)

        send_records(
            df=df,
            topic=args.topic,
            interval_seconds=args.interval_seconds,
            max_messages=args.max_messages,
            producer=producer,
            dry_run=args.dry_run,
        )

        if producer is not None:
            producer.flush()
        print("[OK] Producer finished successfully.")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] {exc}")
        return 1
    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    raise SystemExit(main())
