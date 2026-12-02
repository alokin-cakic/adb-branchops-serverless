# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: raw daily branch metrics
# MAGIC Lakeflow Declarative Pipeline table - byte-for-byte identical code to
# MAGIC the hybrid variant of this solution (`adb-branchops-hybrid`). Only the
# MAGIC resource definition's compute (serverless vs classic cluster) and the
# MAGIC `schema_prefix` configuration value differ between the two repos -
# MAGIC that's the whole point of this pair: isolate the compute comparison
# MAGIC from any code difference.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")
SCHEMA_PREFIX = spark.conf.get("schema_prefix")  # "branchops_sl" or "branchops_hy"


@dp.table(
    name=f"{SCHEMA_PREFIX}_bronze.daily_metrics_raw",
    comment="Raw daily branch operational metrics ingested via Autoloader.",
)
def daily_metrics_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(LANDING_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
    )
