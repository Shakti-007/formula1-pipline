# Databricks notebook source
# MAGIC %run  ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/03.Silver-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql import functions as f

# COMMAND ----------

circuits_df = spark.read.table(f"{bronze_database}.circuits").filter(f.col("batch_id") == v_batch_id)

# COMMAND ----------


circuits_selected_df = circuits_df.select(f.col("circuitId"),f.col("circuitName"),f.col("lat"),f.col("long"),f.col("locality"),f.col("country"),f.col("ingestion_timestamp"),f.col("source_file"),f.col("batch_id"))

# COMMAND ----------

circuits_renamed_df = circuits_selected_df.withColumnsRenamed({"circuitId": "circuit_id","circuitName": "circuit_name","lat": "latitude","long": "longitude"})

# COMMAND ----------

circuits_valid_df = circuits_renamed_df.filter(f.col("circuit_id").isNotNull())


# COMMAND ----------

circuits_distinct_df = circuits_valid_df.dropDuplicates(["circuit_id"])

# COMMAND ----------

circuits_final_df = circuits_distinct_df.withColumn('circuit_name',f.initcap(f.col("circuit_name")))\
                                        .withColumn('locality',f.initcap(f.col("locality")))
                                        

# COMMAND ----------

table = f"{silver_database}.circuits"

# COMMAND ----------

write_to_silver(input_df = circuits_final_df, target_table = table,merge_condition = "t.circuit_id = s.circuit_id",columns_to_update=['circuit_name','latitude','longitude','locality','country','ingestion_timestamp','source_file','batch_id'])
display(circuits_final_df)