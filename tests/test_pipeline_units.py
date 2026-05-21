from __future__ import annotations

import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import consumer
from producer import row_to_record


class IdentityPreprocessor:
    def transform(self, features: pd.DataFrame) -> pd.DataFrame:
        return features


class FixedModel:
    def predict_proba(self, transformed):
        return np.array([[0.2, 0.8], [0.7, 0.3]])[: len(transformed)]

    def predict(self, transformed):
        return np.array([1, 0])[: len(transformed)]


class ProducerTests(unittest.TestCase):
    def test_row_to_record_converts_pandas_scalars_and_nulls(self):
        row = pd.Series({"Age": np.int64(40), "Oldpeak": np.float64(1.5), "Missing": np.nan})

        record = row_to_record(row)

        self.assertEqual(record, {"Age": 40, "Oldpeak": 1.5, "Missing": None})


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        consumer._preprocessor = IdentityPreprocessor()
        consumer._model = FixedModel()

    def tearDown(self):
        consumer._preprocessor = None
        consumer._model = None

    def test_build_prediction_documents_returns_mongo_ready_records(self):
        pdf = pd.DataFrame(
            [
                {
                    "Age": 40.0,
                    "Sex": "M",
                    "ChestPainType": "ATA",
                    "RestingBP": 140.0,
                    "Cholesterol": 289.0,
                    "FastingBS": 0.0,
                    "RestingECG": "Normal",
                    "MaxHR": 172.0,
                    "ExerciseAngina": "N",
                    "Oldpeak": 0.0,
                    "ST_Slope": "Up",
                    "HeartDisease": 0,
                }
            ]
        )

        docs = consumer.build_prediction_documents(pdf, epoch_id=7)

        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0]["prediction"], 1)
        self.assertEqual(docs[0]["risk_status"], "HIGH")
        self.assertEqual(docs[0]["probability"], 0.8)
        self.assertEqual(docs[0]["source"], {"topic": "heart-records", "epoch_id": 7})
        self.assertNotIn("_id", docs[0])


if __name__ == "__main__":
    unittest.main()
