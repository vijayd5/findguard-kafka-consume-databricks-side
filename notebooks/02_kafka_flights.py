# Databricks notebook source
# COMMAND ----------

#CHANGE_06DEC2026_secrets_dbutils_lookup
bootstrap_servers = 'pkc-619z3.us-east1.gcp.confluent.cloud:9092'
topic = 'flight_events'

# credentials pulled from Databricks secret scope (never hardcoded)
api_key = dbutils.secrets.get(scope='finguard', key='confluent_api_key')
api_secret = dbutils.secrets.get(scope='finguard', key='confluent_api_secret')

# COMMAND ----------

jaas_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{api_key}" password="{api_secret}";'

# COMMAND ----------

sample_batch = ( spark.read.format("kafka")
                 .option("kafka.bootstrap.servers",bootstrap_servers)
                 .option("subscribe",topic)
                 .option("kafka.security.protocol","SASL_SSL")
                 .option("kafka.sasl.jaas.config",jaas_config)
                 .option("kafka.sasl.mechanism","PLAIN",)
                 .option("startingOffsets","earliest")
                 .load()
                 )

# COMMAND ----------

sample_batch.count()

# COMMAND ----------

sample_batch.display()


# COMMAND ----------

#get count of rows grouped by partions from sample_batch
sample_batch.groupBy('partition').count().display()



# COMMAND ----------

#get max offset per partition
sample_batch.groupBy('partition').max('offset').display()

# COMMAND ----------

from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

parsed = sample_batch.select(col("key").cast("string"), col("value").cast("string"), "topic", "partition", "offset", "timestamp")


# COMMAND ----------

parsed.display()

# COMMAND ----------

                            

from pyspark.sql.types import IntegerType

# 1. Define the expected JSON schema
json_schema = StructType([
    StructField("flight_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("delay_minutes", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])


parsed_batch = (parsed. withColumn("key", col("key").cast("string"))
    .withColumn("data", from_json(col("value"), json_schema))
    .select("key", "data.*", "topic", "partition", "offset", "timestamp")
)

# COMMAND ----------

parsed_batch.count()

# COMMAND ----------

parsed_batch.display()
