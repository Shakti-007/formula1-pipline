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

constructors_df = spark.read.table(f"{bronze_database}.constructors").filter(f.col("batch_id") == v_batch_id)

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

constructors_df = constructors_df.drop("url")

# COMMAND ----------

constructors_renamed_df = constructors_df.withColumnsRenamed({"constructorId": "constructor_id","name": "constructor_name"})

# COMMAND ----------

constructors_distinct_df = constructors_renamed_df.dropDuplicates(["constructor_id"])

# COMMAND ----------

constructors_final_df = constructors_distinct_df.withColumn('nationality',F.initcap(F.col("nationality")))
                                        
                                        

# COMMAND ----------

table = f"{silver_database}.constructors"

# COMMAND ----------

write_to_silver(
    input_df=constructors_final_df,
    target_table=table,
    merge_condition="t.constructor_id = s.constructor_id",
    columns_to_update=[
        "constructor_name",
        "nationality",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)