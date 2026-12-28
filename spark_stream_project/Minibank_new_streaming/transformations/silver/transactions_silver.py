import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json
from pyspark.sql.types import *

@dp.table(
    name="minibank.silver.minibank_silver_transactions"
    ,comment="This dataframe is created from dataframe derived from bronze layer transactions table to be parsed and create silver/refined layer."
)

@dp.expect_or_drop("transaction id null check", "transaction_id IS NOT NULL")
@dp.expect_or_drop("customer id null check", "customer_id IS NOT NULL")
@dp.expect_or_drop("merchant id null check", "merchant_id IS NOT NULL")
@dp.expect_or_drop("card number null check", "card_number IS NOT NULL")
@dp.expect_or_drop("valid amount", "amount > 0")
@dp.expect_or_drop("valid transaction id", "length(transaction_id) == 9")
@dp.expect_or_drop("valid card number", "length(card_number) == 16")

def transactions_silver() -> DataFrame:
    bronze_df=spark.readStream.format("delta").table("minibank_bronze_transactions")

    mySchema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("card_number", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("payment_channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("transaction_timestamp", StringType(), True),
        StructField("is_international", BooleanType(), True),
        StructField("status", StringType(), True),
    ])
    parsed_df=bronze_df.withColumn("data", F.from_json(F.col("value"), mySchema))
    silver_df=parsed_df.select(
        col("data.*")
        ,col("timestamp")
        ,col("topic").cast("string").alias("kafka_topic")
        ,col("partition").cast("integer").alias("kafka_partition")
        ,col("offset").cast("long").alias("kafka_offset")
        ,col("timestamp").cast("timestamp").alias("broze_timestamp")
        ,F.current_timestamp().cast("timestamp").alias("silver_timestamp")
    )
    return silver_df
