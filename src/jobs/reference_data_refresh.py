# Databricks notebook source
# MAGIC %md
# MAGIC # Reference data refresh - Branch Ops (serverless variant)

# COMMAND ----------

CATALOG = "nlbdr_noncritical"
SCHEMA = "branchops_sl_bronze"
LANDING = "abfss://landing@nlbdrucfcvc55.dfs.core.windows.net/reference"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{LANDING}/branches.csv")
df.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.branches")
print(f"Loaded {CATALOG}.{SCHEMA}.branches: {df.count()} rows")
