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
constructors_schema = StructType([StructField("constructorID", StringType()),
                               StructField("name", StringType()),
                               StructField("nationality", StringType()),
                               StructField("url", StringType())
                               ])

# COMMAND ----------

source_file = f'{landing_folder_path}/{v_batch_id}/constructors.json'

# COMMAND ----------

constructors_df = spark.read.format('json')\
            .option('header','true')\
            .option('mode','FailFast')\
            .schema(constructors_schema)\
            .load(source_file)


# COMMAND ----------

from pyspark.sql import functions as f
constructors_final_df = add_ingestion_metadata(constructors_df)

# COMMAND ----------

table = f'{bronze_database}.constructors'

# COMMAND ----------

write_to_bronze(input_df=constructors_final_df, table_name=table,batch_id = v_batch_id)