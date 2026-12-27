import pandera.pandas as pa

schema = pa.DataFrameSchema({
    "transaction_id": pa.Column(int, unique=True),
    "amount": pa.Column(float, pa.Check.gt(0)),            # > 0
    "hour": pa.Column(int, pa.Check.in_range(0, 23)),
    "distance_km": pa.Column(float, pa.Check.ge(0)),       # >= 0
    "is_foreign": pa.Column(int, pa.Check.isin([0, 1])),
    "is_fraud": pa.Column(int, pa.Check.isin([0, 1])),
})