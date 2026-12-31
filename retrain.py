import sys

import pandas as pd

from db import get_engine
from train import train

RECENT_ROWS = 5000       # latest live transactions (with their true label) from MySQL
REFERENCE_ROWS = 5000    # sample of the original training data, so the model doesn't forget old fraud patterns


def build_retrain_dataset(path="data/retrain.csv"):
    recent = pd.read_sql(
        "SELECT transaction_id, amount, hour, distance_km, is_foreign, is_fraud "
        f"FROM predictions ORDER BY id DESC LIMIT {RECENT_ROWS}",
        get_engine(),
    )
    reference = pd.read_csv("data/transactions.csv").sample(REFERENCE_ROWS, random_state=42)

    df = pd.concat([reference, recent], ignore_index=True)
    df["transaction_id"] = range(len(df))      # ids must be unique for the Pandera schema
    df.to_csv(path, index=False)
    print(f"Retrain dataset: {len(reference)} reference + {len(recent)} recent rows -> {path}")
    return path


if __name__ == "__main__":
    sys.exit(0 if train(build_retrain_dataset()) else 1)