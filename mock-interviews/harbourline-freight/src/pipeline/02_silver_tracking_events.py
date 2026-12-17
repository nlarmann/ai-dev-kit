# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: cleaned tracking events
# MAGIC Owner: Data Engineering (D. Okafor) · Scheduled in `hl_tracking_pipeline`
# MAGIC
# MAGIC Normalises carrier status codes, parses timestamps, de-duplicates, and enriches with shipment and carrier attributes.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "harbourline")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

bronze = spark.table(f"{catalog}.{schema}.bronze_tracking_events")
shipments = spark.table(f"{catalog}.{schema}.shipments")


@F.udf(StringType())
def normalise_status(raw):
    """Map each carrier's status vocabulary onto our canonical statuses."""
    if raw is None:
        return None
    s = raw.strip().lower().replace("-", "_").replace(" ", "_")
    mapping = {
        "pu": "PICKED_UP", "picked_up": "PICKED_UP",
        "it": "IN_TRANSIT", "in_transit": "IN_TRANSIT",
        "ofd": "OUT_FOR_DELIVERY", "out_for_delivery": "OUT_FOR_DELIVERY",
        "dlv": "DELIVERED", "delivered": "DELIVERED", "d1": "DELIVERED",
    }
    return mapping.get(s, "UNKNOWN")


# Carrier names for the dashboard
carrier_rows = spark.table(f"{catalog}.{schema}.carriers").collect()
carrier_lookup = {r["carrier_code"]: r["carrier_name"] for r in carrier_rows}


@F.udf(StringType())
def carrier_name(code):
    return carrier_lookup.get(code, "Unknown carrier")


silver = (
    bronze
    .withColumn("status", normalise_status(F.col("status_raw")))
    .withColumn("event_ts", F.to_timestamp("event_ts"))
    .withColumn("received_at", F.to_timestamp("received_at"))
    .withColumn("carrier_name", carrier_name(F.col("carrier_code")))
    .drop("_source_file", "_ingested_at")
    .dropDuplicates()
    .join(shipments.select("shipment_id", "customer_id", "lane_id", "pickup_ts", "promised_delivery_ts"),
          "shipment_id", "left")
)

silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.silver_tracking_events")

# COMMAND ----------

print(spark.table(f"{catalog}.{schema}.silver_tracking_events").count(), "rows in silver")
