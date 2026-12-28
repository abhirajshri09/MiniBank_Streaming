import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json
from pyspark.sql.types import *

@dp.table(
    name="minibank.silver.minibank_silver_fraudWatchlist"
    ,comment="This dataframe is created from dataframe derived from bronze layer fraudWatchlist table to be parsed and create silver/refined layer."
)

def fraudWatchlist_silver() -> DataFrame:
    bronze_df=spark.readStream.format("delta").table("minibank_bronze_fraudWatchlist")

    silver_df=bronze_df.select(
                col("action").cast("string").alias("action"),
                col("city").cast("string").alias("city"),
                col("country").cast("string").alias("country"),
                F.to_timestamp(col("effective_from"), "dd-MMM-yyyy HH:mm:ss").alias("effective_from"),
                col("entity_id").cast("string").alias("entity_id"),
                col("reason_code").cast("string").alias("reason_code"),
                col("reason_description").cast("string").alias("reason_description"),
                col("reported_by").cast("string").alias("reported_by"),
                col("reported_source").cast("string").alias("reported_source"),
                col("risk_level").cast("string").alias("risk_level"),
                col("status").cast("string").alias("status"),
                col("watch_type").cast("string").alias("watch_type"),
                col("watchlist_id").cast("string").alias("watchlist_id"),
                col("_rescued_data").cast("string").alias("_rescued_data"),
                col("file_path"),
                col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
                F.current_timestamp().alias("silver_ingestion_timestamp")
    )
    return silver_df
