# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: reporting tables for the exec dashboard
# MAGIC Owner: Data Engineering (D. Okafor) · Scheduled in `hl_tracking_pipeline`
# MAGIC
# MAGIC * `gold_delivery_performance` – one row per delivered event, with on-time flag (dashboard: On-time % by carrier)
# MAGIC * `gold_shipment_latest_status` – latest known status and ETA per shipment (dashboard: In-transit board, and the planned customer ETA portal)
# MAGIC * `gold_customer_daily_kpis` – shipments, revenue and on-time % per customer per day (dashboard: Customer health)

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "harbourline")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

silver = spark.table(f"{catalog}.{schema}.silver_tracking_events")
shipments = spark.table(f"{catalog}.{schema}.shipments")
customers = spark.table(f"{catalog}.{schema}.customers")

# COMMAND ----------

# On-time = delivered within the promised window. Ops agreed a 1-day grace period for carrier scan delays.
delivery_performance = (
    silver.filter(F.col("status") == "DELIVERED")
    .withColumn("on_time", F.col("event_ts") <= F.col("promised_delivery_ts") + F.expr("INTERVAL 1 DAY"))
    .select("shipment_id", "customer_id", "carrier_code", "carrier_name", "lane_id",
            F.col("event_ts").alias("delivered_ts"), "promised_delivery_ts", "on_time")
)
delivery_performance.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_delivery_performance")

# COMMAND ----------

# Latest status per shipment, recomputed over full history each run
w = Window.partitionBy("shipment_id").orderBy(F.col("event_ts").desc())
latest = (
    silver.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    .withColumn("eta_ts", F.when(F.col("status") == "DELIVERED", F.col("event_ts"))
                .otherwise(F.greatest(F.col("promised_delivery_ts"), F.col("event_ts") + F.expr("INTERVAL 4 HOURS"))))
    .select("shipment_id", "customer_id", "carrier_name", "status", "event_ts", "lat", "lon",
            "promised_delivery_ts", "eta_ts")
)
latest.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_shipment_latest_status")

# COMMAND ----------

# Customer x day grid so the dashboard shows zero-activity days too
calendar = spark.sql("SELECT explode(sequence(DATE'2025-06-01', DATE'2026-11-30')) AS kpi_date")
grid = customers.select("customer_id", "customer_name", "segment").crossJoin(calendar)

daily = (
    shipments.withColumn("kpi_date", F.to_date("pickup_ts"))
    .groupBy("customer_id", "kpi_date")
    .agg(F.count("*").alias("shipments"), F.sum("freight_charge_usd").alias("revenue_usd"))
)
ontime = (
    spark.table(f"{catalog}.{schema}.gold_delivery_performance")
    .withColumn("kpi_date", F.to_date("delivered_ts"))
    .groupBy("customer_id", "kpi_date")
    .agg(F.avg(F.col("on_time").cast("double")).alias("on_time_pct"))
)
customer_daily = (
    grid.join(daily, ["customer_id", "kpi_date"], "left")
    .join(ontime, ["customer_id", "kpi_date"], "left")
    .fillna({"shipments": 0, "revenue_usd": 0.0})
)
customer_daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_customer_daily_kpis")

# COMMAND ----------

display(spark.sql(f"SELECT AVG(CAST(on_time AS DOUBLE)) AS on_time_pct FROM {catalog}.{schema}.gold_delivery_performance"))
