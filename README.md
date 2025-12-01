# End-to-End Forex Data Lakehouse on Databricks
## Project Overview
This project implements a scalable Lakehouse Architecture (Medallion) to process high-resolution intraday Forex data. It ingests raw JSONL data from AWS S3, processes it into a clean Delta Lake schema, and aggregates it into various timeframes (15m, 1h, 1d) with technical indicators for financial analysis.
Goal: Transform raw 1 minute data into analysis-ready candlesticks with Moving Averages, RSI, and Bollinger Bands using distributed computing.

## Architecture
```mermaid
graph LR
    S3[AWS S3 Raw Data] -->|Auto Loader| Bronze[(Bronze Layer<br/>Raw Ingestion)]
    Bronze -->|Structured Streaming| Silver[(Silver Layer<br/>Cleaned & Merged)]
    Silver -->|Spark & Pandas UDF| Gold[(Gold Layer<br/>Aggregated Indicators)]
    Gold --> Dashboard[Charting / BI]
```

## Tech Stack
- Platform: Databricks, AWS
- Language: PySpark, SQL, Python
- Storage: S3, Delta Lake (Unity Catalog)
- Ingestion: Databricks Auto Loader (cloudFiles)
- Orchestration: Databricks Workflows (Jobs)
- Analytics: Pandas UDFs (Vectorised), Plotly

## Pipeline Details
1. Bronze Layer (Ingestion)
    - Uses Auto Loader for incremental ingestion of JSONL files.
    - Schema evolution enabled to handle drift.
    - Stores metadata for audit trails.
2. Silver Layer (Transformation)
    - Performs Upsert logic using `DeltaTable.merge()`.
    - Handles deduplication of overlapping timeframe data.
    - Enforces data typing and schema validation.
    - Optimisation: Uses Liquid Clustering on (ticker, datetime).
3. Gold Layer (Feature Engineering)
    - Orchestrates the generation of multiple timeframes (5m, 15m, 1h, 1d).
    - Uses Pandas UDFs (Grouped Map) to efficiently calculate technical indicators via vectorisation (native Spark functions do not support recursive financial calculations efficiently):
        - SMA / EMA
        - MACD
        - Bollinger Bands
        - Log Returns

## Chart Example
![Example charting](assets/chart_screenshot.png)

## Project Structure
- notebooks/includes/: Utility functions for market data analysis.
- notebooks/01_Bronze: Streaming ingestion logic.
- notebooks/02_Silver: Data quality and upsert logic.
- notebooks/03_Gold: Orchestration of feature engineering.