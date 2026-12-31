# Real-Time Bank Fraud Detection: Big Data & MLOps

A streaming pipeline that scores bank card transactions for fraud in real time, watches its own data for drift, and retrains itself when fraudsters change behavior.

**Stack:** Kafka · Spark Structured Streaming · MLflow · MySQL · Grafana · Airflow · Evidently · DVC · Pandera · GitHub Actions

## Architecture

```mermaid
flowchart LR
    G["Generator<br/>(fixed seed + drift mode)"] -->|JSON transactions| K[("Kafka<br/>topic: transactions")]
    K --> S["Spark Structured Streaming<br/>(5 s micro-batches)"]
    M["MLflow Model Registry<br/>fraud-detector@production"] -->|loads, hot-reloads| S
    S -->|predictions| DB[("MySQL<br/>table: predictions")]
    DB --> GR["Grafana<br/>throughput · frauds · alerts · live recall"]

    subgraph AF["Airflow"]
        D1["drift_monitoring<br/>(hourly)"] --> E["Evidently<br/>drift check"]
        E -->|drift| R["retrain.py<br/>+ quality gate"]
        E -->|no drift| N["skip"]
        D2["scheduled_retraining<br/>(weekly)"] --> R
    end

    DB -->|last 2000 live rows| E
    R -->|new version → @production| M
    V["DVC + Pandera<br/>versioned, validated data"] --> R
```

| Component | Role |
|---|---|
| `generator.py` | Synthetic card transactions (2% fraud), reproducible with a seed; `drift=True` simulates fraudsters adapting |
| `producer.py` | Sends transactions one by one to Kafka (~20 to 50 / s) |
| `stream.py` | Spark reads Kafka, loads `@production` from MLflow, predicts, writes to MySQL; reloads the model automatically when a new version is promoted |
| `validate.py` | Pandera schema: types and value ranges checked before any training |
| `train.py` | Random Forest, logged in MLflow; **quality gate**: promoted to `@production` only if recall ≥ 0.80 |
| `drift_check.py` | Evidently compares the last 2000 live transactions with the training data |
| `retrain.py` | Builds a dataset from recent live data + a sample of the original data, then calls `train.py` |
| `dags/fraud_dags.py` | `drift_monitoring` (drift check → retrain if alert) and `scheduled_retraining` (weekly) |
| `grafana/` | Provisioned datasource + dashboard |
| `data/*.dvc` | DVC-versioned datasets |

## Results (live demo)

| Phase | Model | Live recall |
|---|---|---|
| Normal traffic | v1 | 88% |
| Fraudsters adapt (drift mode) | v1 | **36%** |
| Evidently alert → Airflow retrain → hot reload | v2 | **76%** |

See [RAPPORT.md](RAPPORT.md) for the metric choice, threshold, drift analysis and system reaction.

## How to run

**Requirements:** Docker, Python 3.12, Java 17.

```bash
# 1. Python environment
python3 -m venv .venv
echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64' >> .venv/bin/activate
source .venv/bin/activate
pip install -r requirements.txt

# 2. Secrets
cp .env.example .env        # then set your own passwords

# 3. Infrastructure: Kafka, MySQL, Grafana
docker compose up -d

# 4. Data + first model
python generator.py         # or: dvc pull
python train.py             # → fraud-detector v1 @production

# 5. Streaming (terminal A)
python stream.py

# 6. Traffic (terminal B)
python producer.py --n 3000 --rate 50            # normal
python producer.py --drift --n 5000 --rate 50    # fraudsters adapt
```

**Airflow** (separate venv):
```bash
python3 -m venv ~/airflow-venv && source ~/airflow-venv/bin/activate
pip install "apache-airflow==3.4.1" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
export AIRFLOW_HOME=~/airflow-fraud
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

| Service | URL |
|---|---|
| Grafana | http://localhost:3000 (admin / admin) |
| Airflow | http://localhost:8080 |
| MLflow | `mlflow ui --backend-store-uri sqlite:///mlflow.db` → http://localhost:5000 |

## CI

GitHub Actions runs on every push (`.github/workflows/ci.yml`):
1. **Tests**: pytest (seed reproducibility, fraud rate, drift mode, schema accepts good data and rejects bad data)
2. **Data validation**: generated data checked against the Pandera schema
3. **Quality gate**: a model is trained; the job fails if recall < 0.80
