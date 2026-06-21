# Databricks notebook source
# DBTITLE 1,Cell 1
# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/02.Bronze-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    IntegerType,
    FloatType
)

results_schema = StructType([
    StructField("date", DateType()),
    StructField("raceName", StringType()),
    StructField("round", IntegerType()),
    StructField("url", StringType()),
    StructField("constructorId", StringType()),
    StructField("season", IntegerType()),
    StructField("driverId", StringType()),
    StructField("grid", IntegerType()),
    StructField("laps", IntegerType()),
    StructField("number", IntegerType()),
    StructField("points", FloatType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("status", StringType())
])

# COMMAND ----------

source_file = f'{landing_folder_path}/{v_batch_id}/sprints'

# COMMAND ----------

sprints_df = spark.read.format('json')\
            .option('header','true')\
            .option('mode','FailFast')\
            .schema(results_schema)\
            .option('multiLine',True)\
            .load(source_file)


# COMMAND ----------

sprints_final_df = add_ingestion_metadata(sprints_df)

# COMMAND ----------

table = f'{bronze_database}.sprints'

# COMMAND ----------

write_to_bronze(input_df=sprints_final_df, table_name=table,batch_id = v_batch_id)