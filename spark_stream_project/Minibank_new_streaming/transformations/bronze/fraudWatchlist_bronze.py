import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json

@dp.table(
    name="minibank.bronze.minibank_bronze_fraudWatchlist"
    ,comment="This dataframe is created from data directly ingested through json files autoload"
)

def fraudWatchlist_bronze() -> DataFrame: 
    source="/Volumes/minibank/source/fraud_watchlist/source_data"
    input_stream=(spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "True")
            .load(source)
        )
    parsed_stream_df=input_stream.select(
                col("action").cast("string").alias("action"),
                col("city").cast("string").alias("city"),
                col("country").cast("string").alias("country"),
                col("effective_from").cast("string").alias("effective_from"),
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
                col("_metadata.file_path").alias("file_path"),
                F.current_timestamp().alias("ingestion_timestamp")
        )
        #the feature is that we dont need to maintain checkpoint and all for streaming df in this case
    return parsed_stream_df