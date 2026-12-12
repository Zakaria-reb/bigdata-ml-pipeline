CREATE TABLE IF NOT EXISTS telco_db.customers_clean (
  customerID STRING, gender STRING, SeniorCitizen INT, Partner STRING,
  Dependents STRING, tenure INT, PhoneService STRING, MultipleLines STRING,
  InternetService STRING, OnlineSecurity STRING, OnlineBackup STRING,
  DeviceProtection STRING, TechSupport STRING, StreamingTV STRING,
  StreamingMovies STRING, Contract STRING, PaperlessBilling STRING,
  PaymentMethod STRING, MonthlyCharges DOUBLE, TotalCharges DOUBLE, label DOUBLE
) STORED AS PARQUET;