# Databricks notebook source
# DBTITLE 1,Cell 1
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def write_to_silver(input_df,target_table,merge_condition,columns_to_update):
    final_df = (input_df.withColumn("created_timestamp", F.current_timestamp())
                        .withColumn("updated_timestamp", F.current_timestamp()))
    if not spark.catalog.tableExists(target_table):
       (
            final_df.write.format('delta').mode('overwrite').saveAsTable(target_table)
       )
    else:
        DeltaTable.forName(spark,target_table)
        update_map = {Column:f"s.{Column}" for Column in columns_to_update}
        update_map["updated_timestamp"] = "s.updated_timestamp"
        (
            DeltaTable.forName(spark,target_table)
            .alias("t")
            .merge(
                final_df.alias("s"),
                merge_condition,
            )
            .whenMatchedUpdate(
                condition="s.updated_timestamp>=t.updated_timestamp",
                set=update_map
            )
            .whenNotMatchedInsertAll()
            .execute())