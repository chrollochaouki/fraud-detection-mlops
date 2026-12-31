import sys

import mlflow
import pandas as pd
from mlflow import MlflowClient
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import f1_score, precision_score, recall_score
from sklearn.model_selection import train_test_split

from validate import schema

MODEL_NAME = "fraud-detector"
FEATURES = ["amount", "hour", "distance_km", "is_foreign"]
MIN_RECALL = 0.80


def train(path="data/transactions.csv"):
    df = schema.validate(pd.read_csv(path))
    X, y = df[FEATURES], df["is_fraud"]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    mlflow.set_tracking_uri("sqlite:///mlflow.db")
    mlflow.set_experiment("fraud-detection")

    with mlflow.start_run():
        model = RandomForestClassifier(n_estimators=100, class_weight="balanced", random_state=42)
        model.fit(X_train, y_train)
        preds = model.predict(X_test)

        recall = recall_score(y_test, preds)
        precision = precision_score(y_test, preds)
        mlflow.log_param("data", path)
        mlflow.log_metric("recall", recall)
        mlflow.log_metric("precision", precision)
        mlflow.log_metric("f1", f1_score(y_test, preds))

        info = mlflow.sklearn.log_model(
            model,
            name="model",
            registered_model_name=MODEL_NAME,
            input_example=X_train.head(5),
            skops_trusted_types=["sklearn.tree._tree.Tree"],
        )

    print(f"recall={recall:.2f} precision={precision:.2f}")

    passed = recall >= MIN_RECALL
    if passed:
        MlflowClient().set_registered_model_alias(MODEL_NAME, "production", info.registered_model_version)
        print(f"Quality gate PASSED: version {info.registered_model_version} is now @production")
    else:
        print(f"Quality gate FAILED: recall below {MIN_RECALL}, model not promoted")
    return passed


if __name__ == "__main__":
    sys.exit(0 if train() else 1)