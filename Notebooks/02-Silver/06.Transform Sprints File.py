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

Sprints_df = spark.read.table(f"{bronze_database}.sprints").filter(f.col("batch_id") == v_batch_id)

# COMMAND ----------

from pyspark.sql import functions as F

Sprints_selected_df = Sprints_df.select(
    F.col("season"),
    F.col("round"),
    F.col("constructorId"),
    F.col("driverId"),
    F.col("date"),
    F.col("raceName"),
    F.col("grid"),
    F.col("laps"),
    F.col("number"),
    F.col("points"),
    F.col("position"),
    F.col("positionText"),
    F.col("status"),
    F.col("ingestion_timestamp"),
    F.col("source_file"),
    F.col("batch_id")
)

# COMMAND ----------

sprints_renamed_df = Sprints_selected_df.withColumnsRenamed({"constructorId": "constructor_id","driverId":"driver_id", "raceName": "race_name","date": "race_date", "grid": "grid_position", "laps": "completed_laps","number": "car_number","position":"final_position","positionText":"final_position_text"})

# COMMAND ----------

sprints_valid_df = sprints_renamed_df.filter(
    (F.col("season").isNotNull()) &
    (F.col("round").isNotNull()) &
    (F.col("constructor_id").isNotNull()) &
    (F.col("driver_id").isNotNull())
)

# COMMAND ----------

sprints_distinct_df = sprints_valid_df.dropDuplicates(["season","round","constructor_id","driver_id"])

# COMMAND ----------

sprints_final_df = sprints_distinct_df.withColumn('race_name',F.initcap(F.col("race_name")))
                                        

# COMMAND ----------

table = f"{silver_database}.sprints"

# COMMAND ----------

write_to_silver(
    input_df=sprints_final_df,
    target_table= table,
    merge_condition="t.season = s.season AND t.round = s.round AND t.constructor_id = s.constructor_id AND t.driver_id = s.driver_id",
    columns_to_update=[
        "race_name",
        "race_date",
        "grid_position",
        "completed_laps",
        "car_number",
        "points",
        "final_position",
        "final_position_text",
        "status",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)
