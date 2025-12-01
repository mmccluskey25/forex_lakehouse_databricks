-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS workspace.trading_bronze;
CREATE SCHEMA IF NOT EXISTS workspace.trading_silver;
CREATE SCHEMA IF NOT EXISTS workspace.trading_gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Connect to AWS S3 for forex raw data that is being gathered by AWS Lambda:

-- COMMAND ----------

CREATE EXTERNAL VOLUME workspace.trading_bronze.forex_raw_data
  LOCATION 's3://{{raw-data-bucket}}/' -- configure via external parameter

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Create volumes to store checkpoint and schema files

-- COMMAND ----------

CREATE VOLUME workspace.trading_bronze.etl_metadata

-- COMMAND ----------

CREATE VOLUME workspace.trading_silver.etl_metadata

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Create silver table with data types and take advantage of liquid clustering

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.trading_silver.silver_forex (
  ticker STRING,
  datetime TIMESTAMP,
  open DOUBLE,
  high DOUBLE,
  low DOUBLE,
  close DOUBLE,
  volume DOUBLE
)
CLUSTER BY (ticker, datetime);

-- COMMAND ----------

