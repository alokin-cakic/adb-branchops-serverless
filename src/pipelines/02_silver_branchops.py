# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: enriched daily branch metrics
# MAGIC Byte-for-byte identical to `adb-branchops-hybrid`'s copy of this file.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SCHEMA_PREFIX = spark.conf.get("schema_prefix")
CATALOG = "nlbdr_noncritical"


@dp.table(
    name=f"{SCHEMA_PREFIX}_silver.daily_metrics_enriched",
    comment="Branch metrics enriched with branch reference + derived productivity metric.",
)
def daily_metrics_enriched():
    metrics = dp.read_stream(f"{SCHEMA_PREFIX}_bronze.daily_metrics_raw")
    branches = spark.table(f"{CATALOG}.{SCHEMA_PREFIX}_bronze.branches")

    return metrics.join(branches, "branch_id", "left").withColumn(
        "transactions_per_staff", F.col("teller_transactions") / F.col("staff_count")
    )
