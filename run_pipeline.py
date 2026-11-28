"""
run_pipeline.py
----------------
Runs the complete Meridian Data Pipeline to ML Model end-to-end:
  1. Extract: Sales, Customers, Inventory CSVs
  2. Validate: Great Expectations (Completeness, Uniqueness, Timeliness, Accuracy, Consistency)
  3. Quarantine: Export failed rows to CSV + summary JSON in include/quarantine/
  4. AI Explainer: Generate plain-English root cause analysis & alert
  5. Slack Alert: Dispatch or log notification
  6. Transform: Merge clean sales with customer and inventory dimensions
  7. Load: Ingest clean dataset into DuckDB warehouse (include/warehouse.duckdb -> meridian_daily)
  8. ML Forecast: Train Linear Regression model, evaluate MAE/R², forecast 7-day revenue, store in ml_predictions
"""

import os
import sys
import json
import io
import pandas as pd
import duckdb
import pendulum

# Setup paths
BASE_DIR       = os.path.dirname(os.path.abspath(__file__))
INCLUDE_DIR    = os.path.join(BASE_DIR, "include")
DATA_DIR       = os.path.join(INCLUDE_DIR, "data")
WAREHOUSE_DB   = os.path.join(INCLUDE_DIR, "warehouse.duckdb")
QUARANTINE_DIR = os.path.join(INCLUDE_DIR, "quarantine")

if INCLUDE_DIR not in sys.path:
    sys.path.insert(0, INCLUDE_DIR)

from gx_checks import run_gx_checks
from ai_explainer import explain_failures
from slack_notifier import send_slack_alert
import ml_forecast


def run_pipeline():
    print("\n" + "=" * 65)
    print("   🚀 STARTING MERIDIAN DATA PIPELINE TO ML MODEL")
    print("=" * 65)

    # ── 1. EXTRACT ────────────────────────────────────────────────────────────
    print("\n[Step 1] EXTRACT: Reading CSV files from data directory...")
    sales_df     = pd.read_csv(os.path.join(DATA_DIR, "sales.csv"))
    customers_df = pd.read_csv(os.path.join(DATA_DIR, "customers.csv"))
    inventory_df = pd.read_csv(os.path.join(DATA_DIR, "inventory.csv"))

    print(f"  • Sales records loaded     : {len(sales_df)}")
    print(f"  • Customer records loaded  : {len(customers_df)}")
    print(f"  • Inventory records loaded : {len(inventory_df)}")

    # ── 2. VALIDATE WITH GREAT EXPECTATIONS ───────────────────────────────────
    print("\n[Step 2] VALIDATE: Running Great Expectations data quality checks...")
    gx_result = run_gx_checks(
        sales_df.to_json(),
        customers_df.to_json(),
        inventory_df.to_json(),
    )
    passed_count = gx_result["passed_count"]
    failed_count = gx_result["failed_count"]
    print(f"  • Passed validation: {passed_count} rows")
    print(f"  • Failed validation: {failed_count} rows")

    # ── 3. QUARANTINE ─────────────────────────────────────────────────────────
    print("\n[Step 3] QUARANTINE: Isolating invalid records...")
    os.makedirs(QUARANTINE_DIR, exist_ok=True)
    if failed_count > 0:
        failed_df = pd.read_json(io.StringIO(gx_result["failed"]))
        ts = pendulum.now("UTC").strftime("%Y%m%d_%H%M%S")
        failed_csv_path = os.path.join(QUARANTINE_DIR, f"failed_{ts}.csv")
        summary_json_path = os.path.join(QUARANTINE_DIR, f"summary_{ts}.json")

        failed_df.to_csv(failed_csv_path, index=False)
        with open(summary_json_path, "w") as f:
            json.dump({
                "failed_count": failed_count,
                "passed_count": passed_count,
                "summary":      gx_result["summary"],
                "checked_at":   gx_result["checked_at"],
            }, f, indent=2)

        print(f"  • Quarantined {failed_count} rows to: {failed_csv_path}")
        print(f"  • Summary written to: {summary_json_path}")
    else:
        print("  • No invalid rows found. Quarantine skipped.")

    # ── 4. AI EXPLAINER ───────────────────────────────────────────────────────
    print("\n[Step 4] AI EXPLAINER: Analyzing root causes of quarantined rows...")
    message = explain_failures(gx_result)
    print("  Generated Alert Message:")
    for line in message.strip().split("\n"):
        print(f"    {line}")

    # ── 5. SLACK ALERT ────────────────────────────────────────────────────────
    print("\n[Step 5] NOTIFICATION: Dispatching alert...")
    send_slack_alert(message)

    # ── 6. TRANSFORM ──────────────────────────────────────────────────────────
    print("\n[Step 6] TRANSFORM: Merging clean sales with customer & inventory data...")
    if passed_count == 0:
        print("  ⚠️ No clean rows to transform. Aborting load.")
        return

    clean_sales = pd.read_json(io.StringIO(gx_result["passed"]))
    customers   = pd.read_json(io.StringIO(gx_result["customers"]))
    inventory   = pd.read_json(io.StringIO(gx_result["inventory"]))

    merged = clean_sales.merge(customers, on="customer_id", how="left")
    merged = merged.merge(inventory, on="product_id", how="left")
    print(f"  • Transformed {len(merged)} clean joined records ready for warehouse")

    # ── 7. LOAD TO WAREHOUSE ──────────────────────────────────────────────────
    print(f"\n[Step 7] LOAD: Ingesting into DuckDB warehouse ({WAREHOUSE_DB})...")
    merged["ingested_at"] = pendulum.now("UTC").to_iso8601_string()

    con = duckdb.connect(WAREHOUSE_DB)
    con.execute("""
        CREATE TABLE IF NOT EXISTS meridian_daily AS
        SELECT * FROM merged WHERE 1=0
    """)

    existing_ids = con.execute(
        "SELECT order_id FROM meridian_daily"
    ).fetchdf()["order_id"].tolist()

    new_rows = merged[~merged["order_id"].isin(existing_ids)]

    if len(new_rows) > 0:
        con.execute("INSERT INTO meridian_daily SELECT * FROM new_rows")
        print(f"  • Appended {len(new_rows)} new clean rows")
    else:
        print(f"  • No new rows to append (all {len(merged)} order_ids already present)")

    total_wh_rows = con.execute("SELECT COUNT(*) FROM meridian_daily").fetchone()[0]
    print(f"  • Total rows in warehouse table 'meridian_daily': {total_wh_rows}")
    con.close()

    # ── 8. TRAIN MODEL & FORECAST ─────────────────────────────────────────────
    print("\n[Step 8] ML MODEL: Training Revenue Forecast & Evaluating Performance...")
    df = ml_forecast.load_data()
    X, y, features = ml_forecast.prepare_features(df)
    model, X_test, y_test, pred = ml_forecast.train_model(X, y)
    ml_forecast.show_feature_importance(model, features)
    ml_forecast.predict_next_week(model)

    # Save prediction history to DuckDB
    from sklearn.metrics import mean_absolute_error, r2_score
    mae = mean_absolute_error(y_test, pred)
    r2  = r2_score(y_test, pred)
    next_week = pd.DataFrame({
        "day_of_week":  list(range(7)),
        "month":        [df["month"].max()] * 7,
        "region_enc":   [0] * 7,
        "category_enc": [0] * 7,
    })
    preds = model.predict(next_week)
    weekly_total = float(round(preds.sum(), 2))
    run_date = pendulum.now("UTC").to_date_string()

    con = duckdb.connect(WAREHOUSE_DB)
    con.execute("""
        CREATE TABLE IF NOT EXISTS ml_predictions (
            run_date                  VARCHAR,
            rows_trained_on           INTEGER,
            predicted_weekly_revenue  DOUBLE,
            mae                       DOUBLE,
            r2                        DOUBLE
        )
    """)
    pred_df = pd.DataFrame([{
        "run_date":                 run_date,
        "rows_trained_on":          len(df),
        "predicted_weekly_revenue": weekly_total,
        "mae":                      round(mae, 2),
        "r2":                       round(r2, 2),
    }])
    con.execute("INSERT INTO ml_predictions SELECT * FROM pred_df")
    all_preds = con.execute("SELECT * FROM ml_predictions ORDER BY rowid DESC LIMIT 5").fetchdf()
    print(f"\n  Recent Prediction History in Warehouse:\n{all_preds.to_string(index=False)}")
    con.close()

    ml_forecast.show_dq_impact()

    print("=" * 65)
    print("   ✅ PROCESS COMPLETED SUCCESSFULLY: End-to-End Pipeline & ML Model")
    print("=" * 65 + "\n")


if __name__ == "__main__":
    run_pipeline()
