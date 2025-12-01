# Databricks notebook source
# MAGIC %run ./include/utils

# COMMAND ----------

df_silver = spark.read.table('workspace.trading_silver.silver_forex')

timeframes = {
    '5 minutes': 'm5', 
    '15 minutes': 'm15',
    '30 minutes': 'm30',
    '1 hour': 'H1',
    '1 day': 'D1'
    }

for interval, tf_name in timeframes.items():

    df_resampled = resample_candlesticks(df_silver, interval, tf_name)

    df_final = df_resampled.groupBy('ticker').apply(calculate_indicators)

    df_final.write.mode('overwrite').saveAsTable(f'workspace.trading_gold.forex_{tf_name}')

# COMMAND ----------

