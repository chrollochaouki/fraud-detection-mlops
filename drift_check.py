import json
from pathlib import Path

import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset

from db import get_engine

FEATURES = ["amount", "hour", "distance_km", "is_foreign"]
CURRENT_ROWS = 2000          # compare the last 2000 live transactions...
MIN_DRIFTED_COLUMNS = 1      # ...and raise the alert if at least 1 feature drifted


def check_drift():
    reference = pd.read_csv("data/transactions.csv")[FEATURES]
    current = pd.read_sql(
        f"SELECT {', '.join(FEATURES)} FROM predictions ORDER BY id DESC LIMIT {CURRENT_ROWS}",
        get_engine(),
    )

    Path("reports").mkdir(exist_ok=True)
    if len(current) < 200:
        status = {"drift": False, "reason": "not enough live data", "rows_checked": len(current)}
    else:
        snapshot = Report([DataDriftPreset()]).run(current, reference)
        snapshot.save_html("reports/drift_report.html")
        result = next(
            m["value"] for m in snapshot.dict()["metrics"]
            if m["metric_name"].startswith("DriftedColumnsCount")
        )
        status = {
            "drift": result["count"] >= MIN_DRIFTED_COLUMNS,
            "drifted_columns": int(result["count"]),
            "share": result["share"],
            "rows_checked": len(current),
        }

    Path("reports/drift_status.json").write_text(json.dumps(status))
    print(f"Drift check: {status}")
    return status


if __name__ == "__main__":
    check_drift()