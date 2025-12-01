# Databricks notebook source
import pandas as pd
import numpy as np
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf, PandasUDFType


def resample_candlesticks(df, timeframe: str, timeframe_label: str):
    return (df
        .groupBy('ticker', F.window('datetime', timeframe))
        .agg(
            F.min(F.struct('datetime', 'open')).alias('open_struct'),
            F.max('high').alias('high'),
            F.min('low').alias('low'),
            F.max(F.struct('datetime', 'close')).alias('close_struct'),
            F.sum('volume').alias('volume')
        )
        .select(
            F.col('ticker'),
            F.col('window.start').alias('datetime'),
            F.col('open_struct.open').alias('open'),
            'high', 'low',
            F.col('close_struct.close').alias('close'),
            'volume'
        )
    ).withColumn('timeframe', F.lit(timeframe_label))


schema_cols_list = [
    'ticker string',
    'datetime timestamp',
    'open double',
    'high double', 
    'low double', 
    'close double', 
    'volume double', 
    'log_return double', 
    'macd_line double', 
    'macd_signal double', 
    'sma_20 double', 
    'ema_20 double', 
    'bband_upper double', 
    'bband_lower double'
]

schema_cols_str = ", ".join(schema_cols_list)

@pandas_udf(schema_cols_str, PandasUDFType.GROUPED_MAP)
def calculate_indicators(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values('datetime')

    close = pdf['close']
    pdf['log_return'] = np.log(close).diff()

    # SMA and EMA
    pdf['sma_20'] = close.rolling(window=20).mean()
    pdf['ema_20'] = close.ewm(span=20, adjust=False).mean()

    # MACD
    ema_12 = close.ewm(span=12, adjust=False).mean()
    ema_26 = close.ewm(span=26, adjust=False).mean()

    pdf['macd_line'] = ema_12 - ema_26
    pdf['macd_signal'] = pdf['macd_line'].ewm(span=9, adjust=False).mean()

    # Bollinger Bands
    rolling_std = close.rolling(window=20).std()
    
    pdf['bband_upper'] = pdf['sma_20'] + (rolling_std * 2)
    pdf['bband_lower'] = pdf['sma_20'] - (rolling_std * 2)

    # Fill NaNs produced by rolling windows
    pdf = pdf.fillna(0)

    return pdf[[
        'ticker', 'datetime', 'open', 'high', 'low', 'close', 'volume',
        'log_return', 'macd_line', 'macd_signal', 'sma_20', 'ema_20',
        'bband_upper', 'bband_lower'
    ]]
