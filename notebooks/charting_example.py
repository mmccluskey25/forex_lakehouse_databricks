# Databricks notebook source
import plotly.graph_objects as go
from pyspark.sql.functions import col

df_plot = (spark.table("workspace.trading_gold.forex_m15")
    .filter(col("ticker") == "EUR_USD")
    .filter(col("datetime") >= "2025-11-17")
    .sort("datetime")
    .toPandas()
)

fig = go.Figure()

fig.add_trace(go.Candlestick(
    x=df_plot['datetime'],
    open=df_plot['open'],
    high=df_plot['high'],
    low=df_plot['low'],
    close=df_plot['close'],
    name='OHLC'
))

fig.add_trace(go.Scatter(
    x=df_plot['datetime'],
    y=df_plot['sma_20'],
    mode='lines',
    name='SMA 20',
    line=dict(color='orange', width=1.5)
))

fig.update_layout(
    title='EURUSD - m15',
    yaxis_title='Price',
    xaxis_rangeslider_visible=False,
    template="plotly_dark",
    height=600
)

fig.show()

# COMMAND ----------

