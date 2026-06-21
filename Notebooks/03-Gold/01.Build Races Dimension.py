# Databricks notebook source
# DBTITLE 1,Cell 1
# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/04.Gold-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

circuits_df = spark.read.table(f"{silver_database}.circuits").filter(F.col("batch_id") == v_batch_id)
races_df = spark.read.table(f"{silver_database}.races").filter(F.col("batch_id") == v_batch_id)

# COMMAND ----------

dim_race_df = races_df.join(circuits_df, races_df.circuit_id == circuits_df.circuit_id, "inner").select(races_df.season,races_df.round,races_df.race_name,races_df.race_date,circuits_df.circuit_name,circuits_df.locality,circuits_df.country)

# COMMAND ----------

table = f"{gold_database}.dim_races"

# COMMAND ----------

write_to_gold(input_df = dim_race_df, target_table = table,merge_condition = "t.season = s.season AND t.round = s.round",columns_to_update = ['race_name','race_date','circuit_name','locality','country'])