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

# DBTITLE 1,Cell 3
results_df = (
    spark.read.table(f"{silver_database}.results")
    .withColumn("session_type", F.lit("RACE"))
    .drop("race_name", "race_date", "ingestion_timestamp", "source_file")
)


# COMMAND ----------

# DBTITLE 1,Cell 4
sprints_df = (
    spark.read.table(f"{silver_database}.sprints")
    .withColumn("session_type", F.lit("SPRINT"))
    .drop("race_name", "race_date", "ingestion_timestamp", "source_file")
)

# COMMAND ----------

results_sprint_df = results_df.unionByName(sprints_df)


# COMMAND ----------

# DBTITLE 1,Cell 6
fact_session_result_df = (
    results_sprint_df
    .withColumn("is_win", F.col("final_position") == 1)
    .withColumn("is_podium", F.col("final_position").between(1, 3))
    .withColumn("has_points", F.col("points") > 0)
)

# COMMAND ----------

table = f"{gold_database}.fact_result"

# COMMAND ----------

# DBTITLE 1,Cell 7
write_to_gold(
    input_df=fact_session_result_df,
    target_table= table,
    merge_condition="""
        t.season = s.season
        AND t.round = s.round
        AND t.constructor_id = s.constructor_id
        AND t.driver_id = s.driver_id
        AND t.session_type = s.session_type
    """,
    columns_to_update=[
        "grid_position",
        "completed_laps",
        "car_number",
        "points",
        "final_position",
        "final_position_text",
        "status",
        "is_win",
        "is_podium",
        "has_points"
    ]
)
