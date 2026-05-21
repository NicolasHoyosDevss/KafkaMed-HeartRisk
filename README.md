# KafkaMed

> Real-time cardiac risk monitoring with Kafka, Spark Structured Streaming, scikit-learn, MongoDB, Flask, Docker Compose, and Power BI.

KafkaMed simulates a complete streaming analytics platform: patient records are read from a CSV, published to Kafka, processed with Spark, scored by a Machine Learning model, stored in MongoDB, exposed through a Flask API, and visualized in Power BI.

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7-47A248?logo=mongodb&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-API-000000?logo=flask&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## What this project demonstrates

- Event ingestion with Apache Kafka.
- Streaming processing with PySpark Structured Streaming.
- Batch-trained ML inference inside a streaming pipeline.
- MongoDB persistence for prediction documents.
- REST API integration for BI tools.
- Power BI dashboard fed by a local API.
- Reproducible local infrastructure with Docker Compose.

## Architecture

```mermaid
flowchart LR
    A[CSV dataset<br/>data/raw/heart.csv] --> B[Producer<br/>src/producer.py]
    B -->|patient JSON| C[(Kafka<br/>topic: heart-records)]
    C --> D[Spark Consumer<br/>src/consumer.py]
    D --> E[ML artifacts<br/>preprocessor + model]
    E --> F[(MongoDB<br/>kafkamed.predictions)]
    F --> G[Flask API<br/>src/api.py]
    G --> H[Power BI Dashboard]
    F --> I[MongoDB Compass]
```

Short version:

```text
CSV -> Producer -> Kafka -> Spark -> ML Model -> MongoDB -> Flask API -> Power BI
```

## Repository structure

```text
.
??? artifacts/                 # Small trained model artifacts used by Spark
??? data/raw/heart.csv         # Demo dataset
??? docker/                    # Dockerfiles and per-service dependencies
??? docs/                      # Architecture, API, Power BI and demo docs
??? src/                       # Training, producer, consumer and API code
??? tests/                     # Unit tests
??? docker-compose.yml         # Local orchestration
??? .env.example               # Optional local configuration overrides
??? .gitignore                 # Keeps local/runtime files out of Git
??? README.md
```

## Prerequisites

- Docker Desktop with Docker Compose V2.
- Python 3.11+ if you want to run training/tests locally.
- Power BI Desktop for the dashboard.
- MongoDB Compass is optional, only for inspecting MongoDB visually.

## Quick start

Start the full stack:

```powershell
docker compose up --build -d
```

Check services:

```powershell
docker compose ps
```

Expected services:

| Service | Expected state |
|---|---|
| `kafka` | healthy |
| `mongodb` | healthy |
| `spark-consumer` | up |
| `flask-api` | up on port `5000` |

Send demo patient records:

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.2
```

Check Spark processing:

```powershell
docker compose logs --tail=100 spark-consumer
```

Look for:

```text
[BATCH X] Inserted N predictions into MongoDB.
```

Check API results:

```powershell
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
```

## API endpoints

Base URL:

```text
http://localhost:5000
```

| Endpoint | Description |
|---|---|
| `/` | Health check. |
| `/patients?limit=N` | Patient records with prediction fields. |
| `/predictions?limit=N` | Prediction documents, newest first. |
| `/stats` | Total records, average probability, HIGH/LOW counts. |
| `/risk-summary` | Count grouped by risk status. |

More detail: [`docs/API_REFERENCE.md`](docs/API_REFERENCE.md)

## MongoDB Compass

Use this URI for the Docker MongoDB container:

```text
mongodb://root:example@[::1]:27017/admin?authSource=admin&directConnection=true
```

Then open:

```text
Database:   kafkamed
Collection: predictions
```

Why `[::1]`? On this Windows machine there is also a local MongoDB service on `127.0.0.1:27017`. The IPv6 localhost route targets Docker's published port correctly.

## Power BI

Power BI consumes the Flask API, not MongoDB directly.

Use:

```text
http://localhost:5000/predictions?limit=500
```

Suggested dashboard:

- KPI cards: total patients, HIGH, LOW, average probability, HIGH percentage.
- Risk distribution by `risk_status`.
- Average probability by chest pain type.
- Age vs probability scatter plot.
- High-risk patient table.
- Temporal alert evolution.

Full guide: [`docs/POWERBI_GUIDE.md`](docs/POWERBI_GUIDE.md)

## Training the model

The project already includes small model artifacts in `artifacts/` for demo reproducibility.

To retrain locally:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python src/train_phase1.py --dataset-path data/raw/heart.csv --output-dir artifacts
```

Current metrics:

| Metric | Value |
|---|---:|
| Accuracy | 0.886 |
| Precision | 0.872 |
| Recall | 0.931 |
| F1 | 0.900 |
| AUC-ROC | 0.930 |

## Running tests

```powershell
python -m unittest discover -s tests -v
```

## Demo workflow

For a complete video script with what to show and what to say, read:

- [`docs/DEMO_GUIDE.md`](docs/DEMO_GUIDE.md)

Core demo commands:

```powershell
docker compose up --build -d
docker compose ps
docker compose logs -f spark-consumer
docker compose run --rm producer --max-messages 20 --interval-seconds 0.2
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
```

## Configuration

Default demo credentials are intentionally simple and local-only:

```text
Mongo user: root
Mongo password: example
Database: kafkamed
Collection: predictions
```

To override them, copy `.env.example` to `.env` and edit the values. `.env` is ignored by Git.

## Stop the stack

```powershell
docker compose down
```

To remove MongoDB data and Spark checkpoints as well:

```powershell
docker compose down -v
```

Use `down -v` only when you want a clean demo from zero.

## Documentation

| Document | Purpose |
|---|---|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Technical architecture and data contracts. |
| [`docs/API_REFERENCE.md`](docs/API_REFERENCE.md) | API endpoints and examples. |
| [`docs/POWERBI_GUIDE.md`](docs/POWERBI_GUIDE.md) | Power BI connection, KPIs and visuals. |
| [`docs/DEMO_GUIDE.md`](docs/DEMO_GUIDE.md) | Full presentation/demo script. |
| [`SECURITY.md`](SECURITY.md) | Local security notes and publishing checklist. |
| [`docs/GITHUB_PUBLISHING.md`](docs/GITHUB_PUBLISHING.md) | Steps to initialize, commit and push to GitHub. |

## Academic context

This project was built as a Big Data final project. It focuses on demonstrating an end-to-end data engineering and streaming analytics workflow rather than providing a production medical diagnosis system.

> Medical disclaimer: this is an academic demo. Predictions must not be used for real clinical decisions.
