import numpy as np
import pandas as pd

FRAUD_RATE = 0.02


def generate_transactions(n, seed=42, drift=False):
    rng = np.random.default_rng(seed)
    is_fraud = rng.random(n) < FRAUD_RATE        # True for ~2% of rows
    n_fraud = is_fraud.sum()

    # 1. everyone starts as a normal customer
    amount = rng.lognormal(mean=5.5, sigma=0.8, size=n)
    hour = rng.integers(7, 24, size=n)
    distance_km = rng.exponential(scale=5, size=n)
    is_foreign = rng.random(n) < 0.03

    # 2. overwrite the fraud rows with fraudster behavior
    amount[is_fraud] = rng.lognormal(mean=7.0, sigma=0.8, size=n_fraud)
    night = rng.random(n_fraud) < 0.7            # 70% of frauds happen at night
    hour[is_fraud] = np.where(night, rng.integers(0, 6, size=n_fraud), rng.integers(7, 24, size=n_fraud))
    distance_km[is_fraud] = rng.exponential(scale=200, size=n_fraud)
    is_foreign[is_fraud] = rng.random(n_fraud) < 0.5

    # 3. drift: fraudsters adapt, prices rise
    if drift:
        amount = amount * 1.3
        amount[is_fraud] = rng.lognormal(mean=5.8, sigma=0.8, size=n_fraud)
        hour[is_fraud] = rng.integers(7, 24, size=n_fraud)
        distance_km[is_fraud] = rng.exponential(scale=20, size=n_fraud)

    return pd.DataFrame({
        "transaction_id": np.arange(n),
        "amount": amount.round(2),
        "hour": hour,
        "distance_km": distance_km.round(1),
        "is_foreign": is_foreign.astype(int),
        "is_fraud": is_fraud.astype(int),
    })


if __name__ == "__main__":
    df = generate_transactions(20000, seed=42)
    df.to_csv("data/transactions.csv", index=False)
    print(f"Normal: {len(df)} rows, {df['is_fraud'].sum()} frauds")

    df_drift = generate_transactions(5000, seed=7, drift=True)
    df_drift.to_csv("data/transactions_drift.csv", index=False)
    print(f"Drift:  {len(df_drift)} rows, {df_drift['is_fraud'].sum()} frauds")