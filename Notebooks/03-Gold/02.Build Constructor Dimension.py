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

constructors_df = spark.read.table(f"{silver_database}.constructors").filter(F.col("batch_id") == v_batch_id)

# COMMAND ----------

nationality_df = spark.read.table(f"{gold_database}.nationality_ref")

# COMMAND ----------

dim_constructors_df = constructors_df.join(nationality_df, constructors_df.nationality == nationality_df.nationality, "left").select(constructors_df.constructor_id,constructors_df.constructor_name,constructors_df.nationality,nationality_df.region.alias("nationality_region"))



# COMMAND ----------

table = f"{gold_database}.dim_constructors"

# COMMAND ----------

# DBTITLE 1,Cell 5

write_to_gold(
    input_df=dim_constructors_df,
    target_table= table,
    merge_condition="t.constructor_id = s.constructor_id",
    columns_to_update=[
        "constructor_name",
        "nationality",
        "nationality_region"
    ]
)