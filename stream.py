import os

import mlflow
import pyspark
import warnings
warnings.filterwarnings("ignore", category=FutureWarning)
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, LongType, StructField, StructType
from sqlalchemy import create_engine

load_dotenv()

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
model = mlflow.sklearn.load_model("models:/fraud-detector@production")

# 2. connect to MySQL (credentials from .env)
engine = create_engine(
    f"mysql+pymysql://{os.environ['MYSQL_USER']}:{os.environ['MYSQL_PASSWORD']}"
    f"@localhost:3307/{os.environ['MYSQL_DATABASE']}"
)


def predict_batch(batch_df, batch_id):
    pdf = batch_df.toPandas()
    if pdf.empty:
        return
    pdf["prediction"] = model.predict(pdf[FEATURES])
    pdf["fraud_probability"] = model.predict_proba(pdf[FEATURES])[:, 1]
    pdf.to_sql("predictions", engine, if_exists="append", index=False)
    print(f"Batch {batch_id}: {len(pdf)} transactions, {int(pdf['prediction'].sum())} flagged as fraud")


# 3. start Spark with the Kafka connector
spark = (
    SparkSession.builder.appName("fraud-streaming")
    .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 4. read the Kafka topic as an endless stream
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "latest")
    .load()
)
transactions = raw.select(from_json(col("value").cast("string"), schema).alias("t")).select("t.*")

# 5. for each micro-batch: predict + write to MySQL
query = (
    transactions.writeStream.foreachBatch(predict_batch)
    .option("checkpointLocation", "checkpoints/streaming")
    .trigger(processingTime="5 seconds")
    .start()
)
print("Streaming started, waiting for transactions...")
query.awaitTermination()