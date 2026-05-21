#!/usr/bin/env python
"""Fase 1 de KafkaMed: entrenamiento de modelo de riesgo cardiaco."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler


DEFAULT_DATASET_SLUG = "fedesoriano/heart-failure-prediction"
TARGET_COLUMN = "HeartDisease"


@dataclass
class TrainArtifacts:
    preprocessor_path: Path
    model_path: Path
    metrics_path: Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Entrena modelo de riesgo cardiaco y guarda preprocesador/modelo."
    )
    parser.add_argument(
        "--download-kaggle",
        action="store_true",
        help="Descarga el dataset desde Kaggle antes de entrenar.",
    )
    parser.add_argument(
        "--dataset-slug",
        default=DEFAULT_DATASET_SLUG,
        help=f"Slug de dataset Kaggle (default: {DEFAULT_DATASET_SLUG}).",
    )
    parser.add_argument(
        "--data-dir",
        default="data/raw",
        help="Directorio donde vive o se descargará el CSV.",
    )
    parser.add_argument(
        "--dataset-path",
        default="data/raw/heart.csv",
        help="Ruta final del CSV que se usará para entrenar.",
    )
    parser.add_argument(
        "--output-dir",
        default="artifacts",
        help="Directorio para guardar artefactos del entrenamiento.",
    )
    return parser.parse_args()


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def run_kaggle_download(dataset_slug: str, data_dir: Path, dataset_path: Path) -> None:
    kaggle_bin = shutil.which("kaggle")
    if kaggle_bin is None:
        raise RuntimeError(
            "No se encontró el CLI de Kaggle en PATH. "
            "Instala dependencias y configura tus credenciales de Kaggle antes de continuar."
        )

    ensure_dir(data_dir)

    cmd = [
        kaggle_bin,
        "datasets",
        "download",
        "-d",
        dataset_slug,
        "-p",
        str(data_dir),
        "--force",
        "--unzip",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        details = (completed.stderr or completed.stdout).strip()
        raise RuntimeError(
            "Falló la descarga con Kaggle CLI. Verifica autenticación y permisos. "
            f"Detalle: {details}"
        )

    csv_candidates = sorted(data_dir.glob("*.csv"))
    if not csv_candidates:
        raise RuntimeError(f"No se encontró ningún CSV en {data_dir} después de la descarga.")

    source_csv = csv_candidates[0]
    if source_csv.resolve() != dataset_path.resolve():
        shutil.copy2(source_csv, dataset_path)


def load_and_validate_dataset(dataset_path: Path) -> pd.DataFrame:
    if not dataset_path.exists():
        raise FileNotFoundError(
            f"No se encontró el dataset en {dataset_path}. "
            "Usa --download-kaggle o coloca el archivo manualmente."
        )

    df = pd.read_csv(dataset_path)
    if df.empty:
        raise ValueError("El dataset está vacío.")
    if TARGET_COLUMN not in df.columns:
        raise ValueError(
            f"No existe la columna objetivo '{TARGET_COLUMN}'. "
            f"Columnas encontradas: {list(df.columns)}"
        )
    return df


def build_preprocessor(features: pd.DataFrame) -> ColumnTransformer:
    numeric_cols = features.select_dtypes(include=["number"]).columns.tolist()
    categorical_cols = [col for col in features.columns if col not in numeric_cols]

    transformers: list[tuple[str, Pipeline, list[str]]] = []
    if numeric_cols:
        numeric_pipeline = Pipeline(
            steps=[
                ("imputer", SimpleImputer(strategy="median")),
                ("scaler", StandardScaler()),
            ]
        )
        transformers.append(("num", numeric_pipeline, numeric_cols))

    if categorical_cols:
        categorical_pipeline = Pipeline(
            steps=[
                ("imputer", SimpleImputer(strategy="most_frequent")),
                ("onehot", OneHotEncoder(handle_unknown="ignore")),
            ]
        )
        transformers.append(("cat", categorical_pipeline, categorical_cols))

    if not transformers:
        raise ValueError("No se encontraron columnas para preprocesar.")

    return ColumnTransformer(transformers=transformers, remainder="drop")


def train_model(df: pd.DataFrame) -> tuple[ColumnTransformer, LogisticRegression, dict[str, float], int, int, pd.DataFrame]:
    X = df.drop(columns=[TARGET_COLUMN])
    y = df[TARGET_COLUMN]

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        random_state=42,
        stratify=y,
    )

    preprocessor = build_preprocessor(X_train)
    X_train_transformed = preprocessor.fit_transform(X_train)
    X_test_transformed = preprocessor.transform(X_test)

    model = LogisticRegression(max_iter=1000, random_state=42)
    model.fit(X_train_transformed, y_train)

    y_pred = model.predict(X_test_transformed)
    y_proba = model.predict_proba(X_test_transformed)[:, 1]

    metrics: dict[str, float] = {
        "accuracy": float(accuracy_score(y_test, y_pred)),
        "precision": float(precision_score(y_test, y_pred, zero_division=0)),
        "recall": float(recall_score(y_test, y_pred, zero_division=0)),
        "f1": float(f1_score(y_test, y_pred, zero_division=0)),
        "auc_roc": float(roc_auc_score(y_test, y_proba)),
    }

    sample_for_smoke_test = X_test.head(1).copy()
    return preprocessor, model, metrics, len(X_train), len(X_test), sample_for_smoke_test


def save_artifacts(
    preprocessor: ColumnTransformer,
    model: LogisticRegression,
    metrics: dict[str, float],
    train_size: int,
    test_size: int,
    output_dir: Path,
) -> TrainArtifacts:
    ensure_dir(output_dir)

    preprocessor_path = output_dir / "preprocessor.joblib"
    model_path = output_dir / "model.joblib"
    metrics_path = output_dir / "metrics.json"

    joblib.dump(preprocessor, preprocessor_path)
    joblib.dump(model, model_path)

    payload: dict[str, Any] = {
        **metrics,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "train_size": train_size,
        "test_size": test_size,
    }
    metrics_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return TrainArtifacts(
        preprocessor_path=preprocessor_path,
        model_path=model_path,
        metrics_path=metrics_path,
    )


def run_smoke_inference(
    preprocessor_path: Path,
    model_path: Path,
    sample_input: pd.DataFrame,
) -> None:
    loaded_preprocessor: ColumnTransformer = joblib.load(preprocessor_path)
    loaded_model: LogisticRegression = joblib.load(model_path)
    transformed = loaded_preprocessor.transform(sample_input)
    _ = loaded_model.predict(transformed)


def main() -> int:
    args = parse_args()
    data_dir = Path(args.data_dir)
    dataset_path = Path(args.dataset_path)
    output_dir = Path(args.output_dir)

    ensure_dir(data_dir)
    ensure_dir(output_dir)

    try:
        if args.download_kaggle:
            print(f"[INFO] Descargando dataset Kaggle '{args.dataset_slug}'...")
            run_kaggle_download(args.dataset_slug, data_dir, dataset_path)

        print(f"[INFO] Cargando dataset desde {dataset_path}...")
        df = load_and_validate_dataset(dataset_path)

        print("[INFO] Entrenando Logistic Regression...")
        preprocessor, model, metrics, train_size, test_size, sample_input = train_model(df)

        artifacts = save_artifacts(
            preprocessor=preprocessor,
            model=model,
            metrics=metrics,
            train_size=train_size,
            test_size=test_size,
            output_dir=output_dir,
        )

        run_smoke_inference(
            preprocessor_path=artifacts.preprocessor_path,
            model_path=artifacts.model_path,
            sample_input=sample_input,
        )

        print("[OK] Entrenamiento completado.")
        print(f"[OK] Preprocesador: {artifacts.preprocessor_path}")
        print(f"[OK] Modelo: {artifacts.model_path}")
        print(f"[OK] Métricas: {artifacts.metrics_path}")
        print("[OK] Smoke test de inferencia completado.")
        print(json.dumps(metrics, indent=2))
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
