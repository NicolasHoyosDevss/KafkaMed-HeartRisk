#!/usr/bin/env python
"""Flask REST API for KafkaMed predictions stored in MongoDB."""

from __future__ import annotations

import os
from typing import Any

from flask import Flask, jsonify, request
from pymongo import MongoClient
from pymongo.collection import Collection

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/?authSource=admin")
MONGO_DB = os.environ.get("MONGO_DB", "kafkamed")
MONGO_COLLECTION = os.environ.get("MONGO_COLLECTION", "predictions")
API_PORT = int(os.environ.get("API_PORT", "5000"))
MAX_LIMIT = int(os.environ.get("API_MAX_LIMIT", "500"))

app = Flask(__name__)
mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)


def collection() -> Collection[dict[str, Any]]:
    return mongo_client[MONGO_DB][MONGO_COLLECTION]


def requested_limit(default: int = 100) -> int:
    raw_limit = request.args.get("limit", default, type=int)
    if raw_limit is None or raw_limit < 1:
        return default
    return min(raw_limit, MAX_LIMIT)


@app.route("/")
def health():
    return jsonify({"status": "ok", "service": "kafkamed-api"})


@app.route("/patients")
def patients():
    cursor = collection().find(
        {},
        {
            "_id": 0,
            "patient_data": 1,
            "prediction": 1,
            "probability": 1,
            "risk_status": 1,
            "timestamp": 1,
        },
    ).limit(requested_limit())
    return jsonify(list(cursor))


@app.route("/predictions")
def predictions():
    cursor = collection().find({}, {"_id": 0}).sort("timestamp", -1).limit(requested_limit())
    return jsonify(list(cursor))


@app.route("/stats")
def stats():
    pipeline = [
        {
            "$group": {
                "_id": None,
                "total": {"$sum": 1},
                "avg_probability": {"$avg": "$probability"},
                "high_risk": {"$sum": {"$cond": [{"$eq": ["$risk_status", "HIGH"]}, 1, 0]}},
                "low_risk": {"$sum": {"$cond": [{"$eq": ["$risk_status", "LOW"]}, 1, 0]}},
            }
        }
    ]
    result = list(collection().aggregate(pipeline))
    if not result:
        return jsonify({"total": 0, "avg_probability": 0, "high_risk": 0, "low_risk": 0})

    entry = result[0]
    return jsonify(
        {
            "total": entry["total"],
            "avg_probability": round(entry.get("avg_probability") or 0, 6),
            "high_risk": entry["high_risk"],
            "low_risk": entry["low_risk"],
        }
    )


@app.route("/risk-summary")
def risk_summary():
    pipeline = [{"$group": {"_id": "$risk_status", "count": {"$sum": 1}}}]
    result = list(collection().aggregate(pipeline))
    return jsonify({item["_id"]: item["count"] for item in result if item.get("_id")})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=API_PORT)
