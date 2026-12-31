import os
import warnings

warnings.filterwarnings("ignore", category=FutureWarning)

import mlflow
import pyspark
from dotenv import load_dotenv
from mlflow import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, LongType, StructField, StructType
from sqlalchemy import create_engine

load_dotenv()

MODEL_NAME = "fraud-detector"
FEATURES = ["amount", "hour", "distance_km", "is_foreign"]

schema = StructType([
    StructField("transaction_id", LongType()),
    StructField("amount", DoubleType()),
    StructField("hour", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("is_foreign", IntegerType()),
    StructField("is_fraud", IntegerType()),
])

# 1. load the model labeled @production in MLflow
mlflow.set_tracking_uri("sqlite:///mlflow.db")
client = MlflowClient()
model_version = client.get_model_version_by_alias(MODEL_NAME, "production").version
model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@production")
print(f"Loaded @production model: version {model_version}")

# 2. connect to MySQL (credentials from .env)
engine = create_engine(
    f"mysql+pymysql://{os.environ['MYSQL_USER']}:{os.environ['MYSQL_PASSWORD']}"
    f"@localhost:3307/{os.environ['MYSQL_DATABASE']}"
)


def predict_batch(batch_df, batch_id):
    global model, model_version
    # if Airflow promoted a new model, load it without restarting the stream
    latest = client.get_model_version_by_alias(MODEL_NAME, "production").version
    if latest != model_version:
        model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@production")
        model_version = latest
        print(f"New @production model loaded: version {model_version}")

    pdf = batch_df.toPandas()
    if pdf.empty:
        return
    pdf["prediction"] = model.predict(pdf[FEATURES])
    pdf["fraud_probability"] = model.predict_proba(pdf[FEATUR