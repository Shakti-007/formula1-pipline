# Databricks notebook source
# MAGIC %run ../00-Common/01.Environment-config

# COMMAND ----------

from pyspark.sql import Row

nationality_data = [
    Row(nationality="British", region="Europe"),
    Row(nationality="German", region="Europe"),
    Row(nationality="French", region="Europe"),
    Row(nationality="Italian", region="Europe"),
    Row(nationality="Spanish", region="Europe"),
    Row(nationality="Dutch", region="Europe"),
    Row(nationality="Finnish", region="Europe"),
    Row(nationality="Danish", region="Europe"),
    Row(nationality="Belgian", region="Europe"),
    Row(nationality="Austrian", region="Europe"),
    Row(nationality="Swiss", region="Europe"),
    Row(nationality="Swedish", region="Europe"),
    Row(nationality="Polish", region="Europe"),
    Row(nationality="Portuguese", region="Europe"),
    Row(nationality="Russian", region="Europe"),
    Row(nationality="Monegasque", region="Europe"),

    Row(nationality="Indian", region="Asia"),
    Row(nationality="Japanese", region="Asia"),
    Row(nationality="Chinese", region="Asia"),
    Row(nationality="Thai", region="Asia"),
    Row(nationality="Malaysian", region="Asia"),
    Row(nationality="Singaporean", region="Asia"),

    Row(nationality="American", region="North America"),
    Row(nationality="Canadian", region="North America"),
    Row(nationality="Mexican", region="North America"),

    Row(nationality="Brazilian", region="South America"),
    Row(nationality="Argentine", region="South America"),
    Row(nationality="Colombian", region="South America"),
    Row(nationality="Chilean", region="South America"),

    Row(nationality="Australian", region="Oceania"),
    Row(nationality="New Zealander", region="Oceania"),

    Row(nationality="South African", region="Africa"),
    Row(nationality="Nigerian", region="Africa"),
    Row(nationality="Egyptian", region="Africa"),
    Row(nationality="Kenyan", region="Africa")
]

nationality_df = spark.createDataFrame(nationality_data)



# COMMAND ----------

nationality_df.write.mode("overwrite").format("delta").saveAsTable(f"{gold_database}.nationality_ref")