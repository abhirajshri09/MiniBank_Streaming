import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json


@dp.table(
    name= "minibank.gold.fraud_card_alert"
    ,comment= "This table filters out transactions with fraud card"
)

def fraud_card_alert() -> DataFrame:
    transactions_df=(spark.readStream.table("minibank.silver.minibank_silver_transactions")
        #  .withWatermark("transaction_timestamp", "10 minutes") not required
    )

    fraudWatchlist_df=(spark.read.table("minibank.silver.minibank_silver_fraudwatchlist")
    )
      
    customers_df=(
        spark.read.table("minibank.silver.minibank_silver_customers")
        .select(col("customer_id"))
    )

    #spark handles the broadcast join optimization itself


    final=(transactions_df.alias("t").join(fraudWatchlist_df.alias("f"), col("t.card_number")==col("f.entity_id"), "inner").join(customers_df.alias("c"), col("t.customer_id")==col("c.customer_id"), "inner")
           .select(
               F.concat_ws("_", col("f.watchlist_id"), col("c.customer_id")).alias("alert_id"),
               col("t.transaction_id").alias("transaction_id"),
               col("t.card_number").alias("card_number"),
               col("t.amount").alias("amount"),
               col("t.merchant_id").alias("merchant_id"),
               col("f.risk_level").alias("risk_level"),
               col("t.transaction_timestamp").alias("transaction_timestamp"),
               F.current_timestamp().alias("alert_timestamp")
           )
           )

    return final
