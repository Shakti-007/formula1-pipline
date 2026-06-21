# Databricks notebook source
#Unity catalog Object Names
catalog_name = 'f1incr'
bronze_schema = 'bronze'
silver_schema = 'silver'
gold_schema = 'gold'
bronze_database = catalog_name + '.' + bronze_schema
silver_database = catalog_name + '.' + silver_schema
gold_database = catalog_name + '.' + gold_schema

# COMMAND ----------

landing_folder_path = '/Volumes/f1incr/landing/files'