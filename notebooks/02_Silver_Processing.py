# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, TimestampType
from delta.tables import *

source_table = "workspace.trading_bronze.bronze_forex"
target_table = "workspace.trading_silver.silver_forex"
checkpoint_path = "/Volumes/workspace/trading_silver/etl_metadata/checkpoints/forex_silver"

# COMMAND ----------

def transform_batch(batch_df, batch_id):
    transformed_df = (
        batch_df
        .withColumn("datetime", F.to_timestamp(F.col("datetime")))
        .withColumn("open", F.col("open").cast(DoubleType()))
        .withColumn("high", F.col("high").cast(DoubleType()))
        .withColumn("low", F.col("low").cast(DoubleType()))
        .withColumn("close", F.col("close").cast(DoubleType()))
        .withColumn("volume", F.col("volume").cast(DoubleType()))
    )

    clean_df = transformed_df.select(
        'ticker', 'datetime', 'open', 'high', 'low', 'close', 'volume'
    ).dropDuplicates(['ticker', 'datetime'])

    if not batch_df.sparkSession.catalog.tableExists(target_table):
        clean_df.write.format("delta").saveAsTable(target_table)
    else:
        deltaTable = DeltaTable.forName(batch_df.sparkSession, target_table)

        (deltaTable.alias("t").merge(
            clean_df.alias("s"),
            "t.ticker = s.ticker AND t.datetime = s.datetime"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
        )

# COMMAND ----------

(spark.readStream
  .table(source_table)
  .writeStream
  .foreachBatch(transform_batch)
  .option("checkpointLocation", checkpoint_path)
  .trigger(availableNow=True)
  .start()
)

# COMMAND ----------

