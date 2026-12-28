import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json

@dp.table(
    name="minibank.gold.fraud_transactions"
    ,comment="Transactions that are flagged for braching limit as fraud"
)

def fraud_transactions() -> DataFrame:
    customersDF=spark.read.table("minibank.silver.minibank_silver_customers")
    transactionsDF=spark.readStream.table("minibank.silver.minibank_silver_transactions")

    fraudTransactionsDF=(transactionsDF.alias("t").join(customersDF.alias("c"), on=col("t.customer_id")==col("c.customer_id"), how="left") #streaming DF must be on the left side of a left outer join
        .filter(col("t.amount")>col("c.transaction_limit"))
        .select(
            F.concat_ws("_", F.lit("ALERT"), col("t.transaction_id")).alias("alert_id")
            ,col("c.customer_id")
            ,col("t.transaction_id")
            ,col("t.amount")
            ,col("c.transaction_limit").alias("Setlimit")
            ,col("c.first_name")
            ,col("c.last_name")
            ,col("t.merchant_id")
            ,col("t.merchant_name")
            ,col("t.transaction_timestamp")
            ,col("t.transaction_type")
            ,col("t.status")
            ,col("t.payment_channel")
        )
    )
    return fraudTransactionsDF
