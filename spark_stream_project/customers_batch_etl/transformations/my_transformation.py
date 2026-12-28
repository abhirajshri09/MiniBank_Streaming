import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json

@dp.table(
    name="minibank.silver.minibank_silver_customers"
    ,comment="This dataframe is created from data refinement from raw ingestion through neonDb batch connection in bronze layer"
)

def customers_silver() -> DataFrame:
    bronze_df=spark.readStream.table("minibank.bronze.customers") #reading as stream table utilizing databricks feature of sdp as it created streaming table bronze for smooth pipeline.

    parsed_df=bronze_df.select(
        col("customer_id")
        ,col("first_name")
        ,col("last_name")
        ,col("gender")
        ,col("age")
        ,col("city")
        ,col("state")
        ,col("country")
        ,col("annual_income")
        ,col("customer_segment")
        ,F.to_date(F.date_format(col("account_open_date"), "yyyy-MM-dd")).alias("account_open_date")
        ,col("risk_score")
        ,col("preferred_spending_min")
        ,col("preferred_spending_max")
        ,col("preferred_city")
        ,col("preferred_country")
        ,col("trusted_device_id")
        ,col("card_number")
        ,col("card_type")
        ,col("email")
        ,col("transaction_limit")
        ,col("update_timestamp")
        ,F.current_timestamp().alias("ingestion_timestamp")
    )

    return parsed_df