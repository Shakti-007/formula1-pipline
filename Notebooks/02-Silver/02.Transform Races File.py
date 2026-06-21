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

races_df = spark.read.table(f"{bronze_database}.races").filter(f.col("batch_id") == v_batch_id)

# COMMAND ----------

races_selected_df = races_df.select(f.col("season"),f.col("round"),f.col("raceName"),f.col("date"),f.col("circuitId"),f.col("ingestion_timestamp"),f.col("source_file"),f.col("batch_id"))

# COMMAND ----------

races_renamed_df = races_selected_df.withColumnsRenamed({"circuitId": "circuit_id","raceName": "race_name","date":"race_date"})

# COMMAND ----------

races_distinct_df = races_renamed_df.dropDuplicates(["season","round"])

# COMMAND ----------

races_final_df = races_distinct_df.withColumn('race_name',f.initcap(f.col("race_name")))  

# COMMAND ----------

table = f"{silver_database}.races"

# COMMAND ----------

write_to_silver(
    input_df=races_final_df,
    target_table= table,
    merge_condition="t.season = s.season AND t.round = s.round",
    columns_to_update=[
        "race_name",
        "race_date",
        "circuit_id",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)