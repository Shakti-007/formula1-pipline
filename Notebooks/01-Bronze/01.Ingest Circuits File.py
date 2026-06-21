# Databricks notebook source
# DBTITLE 1,Cell 1
# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/02.Bronze-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType
circuits_schema = StructType([StructField("circuitId", StringType()),
                               StructField("url", StringType()),
                               StructField("circuitName", StringType()),
                               StructField("lat", DoubleType()),
                               StructField("long", DoubleType()),
                               StructField("locality", StringType()),
                               StructField("country", StringType())
                               ])

# COMMAND ----------

source_file = f'{landing_folder_path}/{v_batch_id}/circuits.csv'

# COMMAND ----------

circuit_df = spark.read.format('csv')\
            .option('header','true')\
            .option('mode','FailFast')\
            .schema(circuits_schema)\
            .load(source_file)


# COMMAND ----------

circuit_final_df = add_ingestion_metadata(circuit_df)

# COMMAND ----------

table = f'{bronze_database}.circuits'

# COMMAND ----------

# DBTITLE 1,Cell 8
write_to_bronze(input_df=circuit_final_df, table_name=table,batch_id = v_batch_id)