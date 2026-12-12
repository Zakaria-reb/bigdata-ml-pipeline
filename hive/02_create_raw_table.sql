CREATE EXTERNAL TABLE IF NOT EXISTS telco_db.customers_raw (
  customerID STRING, gender STRING, SeniorCitizen STRING, Partner STRING,
  Dependents STRING, tenure STRING, PhoneService STRING, MultipleLines STRING,
  InternetService STRING, OnlineSecurity STRING, OnlineBackup STRING,
  DeviceProtection STRING, TechSupport STRING, StreamingTV STRING,
  StreamingMovies STRING, Contract STRING, PaperlessBilling STRING,
  PaymentMethod STRING, MonthlyCharges STRING, TotalCharges STRING, Churn STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/data/telco/raw'
TBLPROPERTIES ('skip.header.line.count'='1');