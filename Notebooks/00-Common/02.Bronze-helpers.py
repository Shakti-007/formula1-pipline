# Databricks notebook source
from pyspark.sql import functions as f
def add_ingestion_metadata(df):
    return (df.withColumn('ingestion_timestamp',f.current_timestamp())
                            .withColumn('source_file',f.col('_metadata.file_path'))
)

# COMMAND ----------

def write_to_bronze(input_df,table_name,batch_id):
    final_df =  input_df.withColumn('batch_id',f.lit(batch_id))
    final_df.write.mode('overwrite').partitionBy('batch_id').option('replaceWhere', f"batch_id = '{batch_id}'").saveAsTable(table_name)