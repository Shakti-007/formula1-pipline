# Databricks notebook source
# MAGIC %run  ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/04.Gold-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

Drivers_df = spark.read.table(f"{silver_database}.drivers").filter(F.col("batch_id") == v_batch_id)
nationality_df = spark.read.table(f"{gold_database}.nationality_ref")

# COMMAND ----------

dim_drivers_df = Drivers_df.join(nationality_df, Drivers_df.nationality == nationality_df.nationality, "left").select(Drivers_df.driver_id,Drivers_df.driver_name,Drivers_df.date_of_birth,Drivers_df.nationality,nationality_df.region.alias("nationality_region"))


# COMMAND ----------

table = f"{gold_database}.dim_drivers"

# COMMAND ----------

write_to_gold(
    input_df=dim_drivers_df,
    target_table= table,
    merge_condition="t.driver_id = s.driver_id",
    columns_to_update=[
        "driver_name",
        "date_of_birth",
        "nationality",
        "nationality_region"
    ]
)
