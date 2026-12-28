import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from pyspark.sql.dataframe import DataFrame 
import json

@dp.table(
    name="minibank.bronze.minibank_bronze_transactions"
    ,comment="This dataframe is created from data directly ingested through kafka connection as raw, in bronze layer"
)

def transactions_bronze() -> DataFrame: 

    kafka_connection_json=dbutils.secrets.get(scope="minibank-scope",key="kafka_connection_details")
    kafka_config=json.loads(kafka_connection_json)
    BOOTSTRAP_SERVERS= kafka_config['bootstrap_servers']
    API_KEY= kafka_config['api_key']
    API_SECRET= kafka_config['api_secret']
    TOPIC_NAME= kafka_config['topic']

    jaas_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{API_KEY}" password="{API_SECRET}";'

    stream_df=(spark.readStream.format("kafka")\
                .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)\
                .option("subscribe", TOPIC_NAME)\
                .option("startingOffsets", "earliest")\
                .option("kafka.security.protocol", "SASL_SSL")\
                .option("kafka.sasl.mechanism", "PLAIN")\
                .option("kafka.sasl.jaas.config", jaas_config)\
                .load()
                    )
    parsed_stream_df=stream_df.select(
         col("key").cast("string").alias("key")
            ,col("value").cast("string").alias("value")
            ,col("topic").cast("string").alias("topic")
            ,col("partition").cast("integer").alias("partition")
            ,col("offset").cast("long").alias("offset")
            ,col("timestamp").cast("timestamp").alias("timestamp")
            ,F.current_timestamp().alias("ingestion_timestamp")
        )
        #the feature is that we dont need to maintain checkpoint and all for streaming df in this case
    return parsed_stream_df