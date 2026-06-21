# Databricks notebook source
# DBTITLE 1,Cell 1
# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/02.Bronze-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType,IntegerType,DateType
name_schema = StructType([StructField("givenName", StringType()),
                         StructField("familyName", StringType())
                         ])
drivers_schema = StructType([StructField("driverId", StringType()),
                               StructField("name", name_schema),
                               StructField("dateOfBirth", DateType()),
                               StructField("nationality", StringType()),
                               StructField("url", StringType())
                               ])

# COMMAND ----------

source_file = f'{landing_folder_path}/{v_batch_id}/drivers.json'

# COMMAND ----------

drivers_df = spark.read.format('json')\
            .option('header','true')\
            .option('mode','FailFast')\
            .schema(drivers_schema)\
            .load(source_file)


# COMMAND ----------

from pyspark.sql import functions as f
drivers_final_df = add_ingestion_metadata(drivers_df)

# COMMAND ----------

table = f'{bronze_database}.drivers'

# COMMAND ----------

write_to_bronze(input_df=drivers_final_df, table_name=table,batch_id = v_batch_id)