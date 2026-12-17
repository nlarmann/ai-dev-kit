# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: carrier tracking events
# MAGIC Owner: Data Engineering (D. Okafor) · Scheduled in `hl_tracking_pipeline`
# MAGIC
# MAGIC Loads raw carrier API payloads from the landing volume into `bronze_tracking_events`.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "harbourline")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

LANDING = f"/Volumes/{catalog}/{schema}/landing/tracking_events"

# COMMAND ----------

from pyspark.sql import functions as F

# Read everything in landing so late-arriving carrier files are never missed.
raw = spark.read.json(LANDING)

bronze = (
    raw
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.bronze_tracking_events")

# COMMAND ----------

print(spark.table(f"{catalog}.{schema}.bronze_tracking_events").count(), "rows in bronze")
