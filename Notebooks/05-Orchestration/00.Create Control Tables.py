# Databricks notebook source
# MAGIC %md 
# MAGIC # Create Control Tables

# COMMAND ----------

# MAGIC %md
# MAGIC ![Incremental Data Processing](../../z-course-images/formula1-incremental-data-processing.png "Incremental Data Processing")

# COMMAND ----------

# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

spark.sql(f"""
          CREATE TABLE IF NOT EXISTS {catalog_name}.control_schema.batch_control
            (
                batch_id STRING,
                status STRING,
                created_timestamp TIMESTAMP,
                updated_timestamp TIMESTAMP
            )
          """)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM f1incr.control_schema.batch_control;

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM f1incr.control_schema.batch_control;