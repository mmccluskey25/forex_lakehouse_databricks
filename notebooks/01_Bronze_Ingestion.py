# Databricks notebook source
source_path = "/Volumes/workspace/trading_bronze/forex_raw_data/raw-fx-data/"
checkpoint_path = "/Volumes/workspace/trading_bronze/etl_metadata/checkpoints/forex_bronze"
schema_path = "/Volumes/workspace/trading_bronze/etl_metadata/schemas/forex_bronze"

(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("pathGlobFilter", "*.jsonl")
  .option("cloudFiles.schemaLocation", schema_path)
  .load(source_path)
  .writeStream
  .option("checkpointLocation", checkpoint_path)
  .trigger(availableNow=True)
  .toTable("workspace.trading_bronze.bronze_forex")
)

# COMMAND ----------

