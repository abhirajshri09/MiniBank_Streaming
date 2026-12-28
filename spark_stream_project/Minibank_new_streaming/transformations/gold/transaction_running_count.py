import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json


@dp.table(
    name='minibank.gold.transactions_running_count'
    ,comment="This tells running count for transactions aggregated as per window"
)

def transaction_count() -> DataFrame:
    transactions=(spark.readStream.table("minibank.silver.minibank_silver_transactions")
                  .withWatermark("silver_timestamp", "10 minutes") #small timestamp is good for dashboarding
                  )
    
    final=(
            transactions.groupBy(F.window("transaction_timestamp", "10 minutes", "5 minutes"))
                        .agg(F.count(col("transaction_id")).alias("Transactions_count"))
                        .select(
                                col("window.start").alias("window_start"),
                                col("window.end").alias("window_end"),
                                col("Transactions_count")
                                )
           )
    return final
