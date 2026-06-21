# Databricks notebook source
# MAGIC %run  ../00-Common/01.Environment-config

# COMMAND ----------

# MAGIC %run ../00-Common/03.Silver-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id","")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

drivers_df = spark.read.table(f"{bronze_database}.drivers").filter(F.col("batch_id") == v_batch_id)

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

drivers_df = drivers_df.drop("url")

# COMMAND ----------

drivers_renamed_df = drivers_df.withColumnsRenamed({"driverId": "driver_id","dateofBirth": "date_of_birth"})

# COMMAND ----------

drivers_renamed_df = drivers_renamed_df.withColumn("driver_name",F.concat_ws(" ",F.col("name.givenName"),F.col("name.familyName"))).drop("name")

# COMMAND ----------

drivers_distinct_df = drivers_renamed_df.dropDuplicates(["driver_id"])

# COMMAND ----------

drivers_final_df = drivers_distinct_df.withColumn('nationality',F.initcap(F.col("nationality")))
                                        
                                        

# COMMAND ----------

table = f"{silver_database}.drivers"

# COMMAND ----------

write_to_silver(
    input_df=drivers_final_df,
    target_table= table,
    merge_condition="t.driver_id = s.driver_id",
    columns_to_update=[
        "driver_name",
        "date_of_birth",
        "nationality",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)