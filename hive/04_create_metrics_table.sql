CREATE TABLE IF NOT EXISTS telco_db.model_metrics (
  model_name STRING, accuracy DOUBLE, precision_churn DOUBLE, recall_churn DOUBLE,
  f1_churn DOUBLE, auc DOUBLE, train_time_sec DOUBLE, run_ts TIMESTAMP
) STORED AS PARQUET;