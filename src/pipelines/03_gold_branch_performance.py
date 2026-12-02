# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: monthly branch performance rollup
# MAGIC Byte-for-byte identical to `adb-branchops-hybrid`'s copy of this file.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SCHEMA_PREFIX = spark.conf.get("schema_prefix")


@dp.table(
    name=f"{SCHEMA_PREFIX}_gold.branch_performance",
    comment="Monthly branch performance rollup, ranked by satisfaction (lowest first).",
)
def branch_performance():
    df = dp.read(f"{SCHEMA_PREFIX}_silver.daily_metrics_enriched")

    monthly = df.withColumn("month", F.date_trunc("month", F.col("date"))).groupBy(
        "branch_id", "branch_name", "city", "region", "month"
    ).agg(
        F.avg("footfall_count").alias("avg_footfall"),
        F.avg("teller_transactions").alias("avg_teller_transactions"),
        F.avg("avg_wait_minutes").alias("avg_wait_minutes"),
        F.avg("transactions_per_staff").alias("avg_transactions_per_staff"),
        F.avg("satisfaction_score").alias("avg_satisfaction_score"),
    )

    rank_window = Window.partitionBy("month").orderBy(F.col("avg_satisfaction_score").asc())
    return monthly.withColumn("satisfaction_rank", F.rank().over(rank_window))
