# KafkaMed ? Architecture

KafkaMed is a local end-to-end streaming analytics pipeline for cardiac risk prediction.

## System flow

```mermaid
flowchart LR
    A[Heart CSV] --> B[Producer]
    B -->|JSON events| C[(Kafka topic<br/>heart-records)]
    C --> D[Spark Structured Streaming]
    D --> E[Preprocessor + ML model]
    E --> F[(MongoDB<br/>kafkamed.predictions)]
    F --> G[Flask REST API]
    G --> H[Power BI Dashboard]
    F --> I[MongoDB Compass]
```

## Runtime sequence

```mermaid
sequenceDiagram
    participant CSV as heart.csv
    participant Producer
    participant Kafka as Kafka topic heart-records
    participant Spark as Spark Consumer
    participant ML as sklearn artifacts
    participant Mongo as MongoDB
    participant API as Flask API
    participant BI as Power BI

    Producer->>CSV: read row by row
    Producer->>Kafka: publish patient JSON
    Spark->>Kafka: subscribe/read micro-batches
    Spark->>ML: transform features + predict
    Spark->>Mongo: insert prediction document
    API->>Mongo: query predictions/stats
    BI->>API: refresh JSON dataset
```

## Components

| Component | File/service | Responsibility |
|---|---|---|
| Kafka broker | `docker-compose.yml` / `kafka` | Event broker in KRaft mode. |
| Topic initialization | `docker-compose.yml` / `kafka-init` | Creates `heart-records` before Spark starts. |
| Producer | `src/producer.py` | Reads CSV rows and publishes JSON events to Kafka. |
| Spark consumer | `src/consumer.py` | Reads Kafka stream, applies ML inference, writes MongoDB documents. |
| ML training | `src/train_phase1.py` | Trains logistic regression and saves model artifacts. |
| MongoDB | `docker-compose.yml` / `mongodb` | Stores prediction results. |
| API | `src/api.py` | Exposes MongoDB data as JSON for Power BI. |
| Dashboard | Power BI Desktop | Visualizes KPIs and risk patterns. |

## Data contract

The input CSV must include these columns:

```text
Age, Sex, ChestPainType, RestingBP, Cholesterol, FastingBS,
RestingECG, MaxHR, ExerciseAngina, Oldpeak, ST_Slope, HeartDisease
```

MongoDB prediction documents include:

```json
{
  "patient_data": {},
  "prediction": 1,
  "probability": 0.82,
  "risk_status": "HIGH",
  "timestamp": "...",
  "source": {
    "topic": "heart-records",
    "epoch_id": 1
  }
}
```
