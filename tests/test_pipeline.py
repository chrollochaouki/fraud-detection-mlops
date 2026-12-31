import pandas as pd
import pytest
from pandera.errors import SchemaError

from generator import generate_transactions
from validate import schema


def test_same_seed_gives_same_data():
    a = generate_transactions(500, seed=1)
    b = generate_transactions(500, seed=1)
    pd.testing.assert_frame_equal(a, b)


def test_fraud_rate_is_about_two_percent():
    df = generate_transactions(20000, seed=42)
    assert 0.01 < df["is_fraud"].mean() < 0.03


def test_drift_mode_changes_the_data():
    normal = generate_transactions(5000, seed=3)
    drifted = generate_transactions(5000, seed=3, drift=True)
    assert drifted["amount"].mean() > normal["amount"].mean()


def test_generated_data_passes_validation():
    schema.validate(generate_transactions(1000, seed=5))


def test_validation_rejects_bad_data():
    bad = generate_transactions(10, seed=5)
    bad.loc[0, "amount"] = -50.0
    with pytest.raises(SchemaError):
        schema.validate(bad)
