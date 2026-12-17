# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Generate scaffold data
# MAGIC
# MAGIC Builds the Harbourline Freight replica in your workspace:
# MAGIC
# MAGIC * **`<catalog>.<schema>`** – reference data, shipments, invoices, and a landing volume of raw carrier tracking events (JSON).
# MAGIC * **`<catalog>.<ops_schema>`** – a snapshot of Harbourline's **production** system tables (billing, compute, jobs, query history, audit) for 1 Sep – 30 Nov 2026, exported by their platform team because you do not have access to their workspace.
# MAGIC
# MAGIC The output is deterministic: every run produces the same data. Runtime is a few minutes on serverless.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "harbourline")
dbutils.widgets.text("ops_schema", "harbourline_ops")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
ops_schema = dbutils.widgets.get("ops_schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{ops_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")

LANDING = f"/Volumes/{catalog}/{schema}/landing/tracking_events"

# COMMAND ----------

import math
import random
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

UTC = timezone.utc
rng = random.Random(20261130)


def u(col, k):
    """Deterministic uniform [0,1) from a column and a salt."""
    return F.pmod(F.xxhash64(col, F.lit(k)), F.lit(1_000_000)) / F.lit(1_000_000.0)


def save(df, name, sch=None):
    target = f"{catalog}.{sch or schema}.{name}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"wrote {target}")

# COMMAND ----------

# MAGIC %md ## Reference data

# COMMAND ----------

prefixes = ["Northwind", "Bluegate", "Prairie", "Summit", "Lakeshore", "Ironline", "Redrock", "Keystone",
            "Cedar", "Atlas", "Granite", "Riverbend", "Crescent", "Pinecrest", "Harborview", "Sterling",
            "Meridian", "Frontier", "Silverline", "Oakridge"]
suffixes = ["Haulage", "Logistics", "Express", "Transport", "Carriers", "Freightways"]

carriers = []
for i in range(1, 41):
    style = i % 3
    reliability = round(0.62 + 0.33 * rng.random(), 3)
    carriers.append((i, f"C{i:03d}", f"{prefixes[(i * 7) % 20]} {suffixes[i % 6]}",
                     ["FTL", "LTL", "Parcel"][i % 3], style, reliability))
carriers_df = spark.createDataFrame(
    carriers, "carrier_id INT, carrier_code STRING, carrier_name STRING, primary_mode STRING, api_style INT, reliability DOUBLE")
save(carriers_df.drop("reliability", "api_style"), "carriers")

words_a = ["Apex", "Bright", "Copper", "Delta", "Evergreen", "Falcon", "Golden", "Horizon", "Indigo", "Juniper",
           "Kingfisher", "Lumen", "Maple", "Nova", "Orchard", "Pioneer", "Quarry", "Rapid", "Sable", "Tundra"]
words_b = ["Foods", "Retail", "Pharma", "Industrial", "Home", "Auto Parts", "Electronics", "Beverages",
           "Outdoor", "Medical", "Paper", "Textiles", "Chemicals", "Hardware", "Pet Supply"]
customers = []
for i in range(1, 1501):
    seg = "Enterprise" if i % 10 == 0 else ("Mid-Market" if i % 3 == 0 else "SMB")
    customers.append((i, f"{words_a[i % 20]} {words_b[(i // 20) % 15]} {i:04d}", seg,
                      ["Midwest", "Northeast", "South", "West", "Canada"][i % 5],
                      0.95 if seg == "Enterprise" else 0.90,
                      0.08 if seg == "Enterprise" else 0.0))
customers_df = spark.createDataFrame(
    customers, "customer_id INT, customer_name STRING, segment STRING, region STRING, "
               "contract_on_time_target DOUBLE, sla_penalty_pct DOUBLE")
save(customers_df, "customers")

cities = ["Chicago", "Detroit", "Indianapolis", "Columbus", "Milwaukee", "Minneapolis", "St. Louis", "Kansas City",
          "Memphis", "Nashville", "Atlanta", "Dallas", "Houston", "Denver", "Toronto", "Cleveland", "Pittsburgh",
          "Louisville", "Omaha", "Des Moines"]
lanes = []
for i in range(1, 301):
    o = cities[i % 20]
    d = cities[(i * 7 + 3) % 20]
    if d == o:
        d = cities[(i + 1) % 20]
    lanes.append((i, o, d, 1 + (i * 13) % 6, ["FTL", "LTL", "Parcel"][i % 3]))
lanes_df = spark.createDataFrame(lanes, "lane_id INT, origin_city STRING, destination_city STRING, transit_days INT, mode STRING")
save(lanes_df, "lanes")

# COMMAND ----------

# MAGIC %md ## Shipments and invoices (Jun 2025 – Nov 2026)

# COMMAND ----------

N = 400_000
START = datetime(2025, 6, 1, tzinfo=UTC)
END = datetime(2026, 11, 30, 23, 59, 59, tzinfo=UTC)
START_S = int(START.timestamp())
END_S = int(END.timestamp())
SPAN = END_S - START_S
GROWTH = 0.5  # volume grows ~50% across the period

f = F.col("id") / F.lit(N)
x = (F.sqrt(F.lit(1.0) + F.lit(2 * GROWTH * (1 + GROWTH / 2)) * f) - F.lit(1.0)) / F.lit(GROWTH)

ship = (
    spark.range(N)
    .withColumn("shipment_id", F.format_string("SH%08d", F.col("id")))
    .withColumn("customer_id", (F.pmod(F.xxhash64("id", F.lit(1)), F.lit(1500)) + 1).cast("int"))
    .withColumn("carrier_id", (F.pmod(F.xxhash64("id", F.lit(2)), F.lit(40)) + 1).cast("int"))
    .withColumn("lane_id", (F.pmod(F.xxhash64("id", F.lit(3)), F.lit(300)) + 1).cast("int"))
    .withColumn("pickup_s", (F.lit(START_S) + F.floor(x * F.lit(SPAN))).cast("long"))
    .join(F.broadcast(lanes_df.select("lane_id", "transit_days")), "lane_id")
    .join(F.broadcast(carriers_df.select("carrier_id", "reliability")), "carrier_id")
    .withColumn("promised_s", F.col("pickup_s") + F.col("transit_days") * 86400)
    .withColumn("is_late", u("id", 4) > F.col("reliability"))
    .withColumn("delay_h", F.when(F.col("is_late"), F.lit(1.0) + F.lit(72.0) * u("id", 5) * u("id", 5))
                .otherwise(-F.lit(12.0) * u("id", 5)))
    .withColumn("actual_s", (F.col("promised_s") + F.col("delay_h") * 3600).cast("long"))
    .withColumn("delivered", F.col("actual_s") <= F.lit(END_S))
    .withColumn("weight_kg", F.round(F.lit(50.0) + F.lit(19950.0) * F.pow(u("id", 6), 2), 1))
    .withColumn("freight_charge_usd",
                F.round(F.lit(120.0) + F.col("weight_kg") * 0.018 * F.col("transit_days") * (F.lit(0.8) + F.lit(0.4) * u("id", 7)), 2))
)

shipments = ship.select(
    "shipment_id", "customer_id", "carrier_id", "lane_id",
    F.timestamp_seconds("pickup_s").alias("pickup_ts"),
    F.timestamp_seconds("promised_s").alias("promised_delivery_ts"),
    F.when(F.col("delivered"), F.timestamp_seconds("actual_s")).alias("delivered_ts"),
    F.when(F.col("delivered"), F.lit("DELIVERED")).otherwise(F.lit("IN_TRANSIT")).alias("status"),
    "weight_kg", "freight_charge_usd",
)
save(shipments, "shipments")

invoices = (
    ship.filter("delivered")
    .join(F.broadcast(customers_df.select("customer_id", "sla_penalty_pct")), "customer_id")
    .select(
        F.format_string("INV%08d", F.col("id")).alias("invoice_id"),
        "shipment_id", "customer_id",
        F.to_date(F.timestamp_seconds("actual_s")).alias("invoice_date"),
        F.col("freight_charge_usd").alias("amount_usd"),
        (F.col("actual_s") > F.col("promised_s")).alias("sla_breach"),
        F.round(F.when(F.col("actual_s") > F.col("promised_s"), F.col("freight_charge_usd") * F.col("sla_penalty_pct"))
                .otherwise(F.lit(0.0)), 2).alias("sla_credit_usd"),
    )
)
save(invoices, "invoices")

# COMMAND ----------

# MAGIC %md ## Raw carrier tracking events → landing volume (Oct – Nov 2026)

# COMMAND ----------

WINDOW_S = int(datetime(2026, 10, 1, tzinfo=UTC).timestamp())

status_vocab = F.create_map(
    # api_style 0
    F.lit("0|PICKED_UP"), F.lit("PU"), F.lit("0|IN_TRANSIT"), F.lit("IT"),
    F.lit("0|OUT_FOR_DELIVERY"), F.lit("OFD"), F.lit("0|DELIVERED"), F.lit("DLV"),
    # api_style 1
    F.lit("1|PICKED_UP"), F.lit("Picked Up"), F.lit("1|IN_TRANSIT"), F.lit("In Transit"),
    F.lit("1|OUT_FOR_DELIVERY"), F.lit("Out for delivery"), F.lit("1|DELIVERED"), F.lit("Delivered"),
    # api_style 2
    F.lit("2|PICKED_UP"), F.lit("picked_up "), F.lit("2|IN_TRANSIT"), F.lit("in-transit"),
    F.lit("2|OUT_FOR_DELIVERY"), F.lit("ofd"), F.lit("2|DELIVERED"), F.lit("delivered"),
)

ev = (
    ship.filter(F.col("pickup_s") >= F.lit(WINDOW_S))
    .join(F.broadcast(carriers_df.select("carrier_id", "carrier_code", "api_style")), "carrier_id")
    .withColumn("n_pings", F.col("transit_days") * 2)
    .withColumn("i", F.explode(F.sequence(F.lit(0), F.col("n_pings") + 2)))
    .withColumn("canonical", F.when(F.col("i") == 0, "PICKED_UP")
                .when(F.col("i") <= F.col("n_pings"), "IN_TRANSIT")
                .when(F.col("i") == F.col("n_pings") + 1, "OUT_FOR_DELIVERY")
                .otherwise("DELIVERED"))
    .withColumn("event_s", F.when(F.col("i") == 0, F.col("pickup_s"))
                .when(F.col("i") <= F.col("n_pings"), F.col("pickup_s") + F.col("i") * 43200)
                .when(F.col("i") == F.col("n_pings") + 1, F.col("actual_s") - 14400)
                .otherwise(F.col("actual_s")))
    .filter((F.col("event_s") <= F.lit(END_S)) & (F.col("event_s") <= F.col("actual_s")))
    .filter((F.col("canonical") == "IN_TRANSIT") | (F.col("canonical") == "PICKED_UP") | F.col("delivered"))
    .withColumn("event_id", F.concat_ws("-", "shipment_id", F.col("i").cast("string")))
    .withColumn("status_raw", F.when((F.col("api_style") == 2) & (F.col("canonical") == "DELIVERED") & (u("event_id", 8) < 0.3), F.lit("D1"))
                .otherwise(status_vocab[F.concat_ws("|", F.col("api_style").cast("string"), "canonical")]))
    .withColumn("ingest_s", F.col("event_s") + F.lit(120) + F.floor(u("event_id", 10) * 1680).cast("long"))
    .withColumn("lat", F.round(F.lit(29.0) + u("event_id", 11) * 17, 5))
    .withColumn("lon", F.round(-F.lit(104.0) + u("event_id", 12) * 25, 5))
)

dups = (ev.filter(u("event_id", 9) < 0.06)
        .withColumn("ingest_s", F.col("ingest_s") + F.lit(3600) + F.floor(u("event_id", 13) * 126000).cast("long")))

raw = (
    ev.unionByName(dups)
    .filter(F.col("ingest_s") <= F.lit(END_S + 3 * 86400))
    .select(
        "event_id", "shipment_id", "carrier_code", "status_raw",
        F.date_format(F.timestamp_seconds("event_s"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_ts"),
        F.date_format(F.timestamp_seconds("ingest_s"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("received_at"),
        "lat", "lon",
        F.lit("2.1").alias("payload_version"),
        F.to_date(F.timestamp_seconds("ingest_s")).cast("string").alias("dt"),
    )
)

(raw.repartition("dt").write.mode("overwrite").partitionBy("dt").json(LANDING))
print(f"wrote raw tracking events to {LANDING}")

# COMMAND ----------

# MAGIC %md ## Production system-table snapshot (`ops_schema`)
# MAGIC
# MAGIC Shapes are simplified versions of `system.billing.*`, `system.compute.*`, `system.lakeflow.*`, `system.query.history` and `system.access.audit`. See `context/04_ops_snapshot_dictionary.md`.

# COMMAND ----------

WS = "4417203389216650"
OPS_START = datetime(2026, 9, 1, tzinfo=UTC)
OPS_HOURS = 91 * 24
hours = [OPS_START + timedelta(hours=h) for h in range(OPS_HOURS)]


def frac(ts, a, b):
    return min(1.0, max(0.0, (ts - a).total_seconds() / (b - a).total_seconds()))


def is_weekday(ts):
    return ts.weekday() < 5


def biz_hours(ts):
    # Harbourline HQ is Chicago (UTC-6 in Nov, UTC-5 in Sep/Oct). Business day ~ 08:00-18:00 local.
    return 13 <= ts.hour <= 23


SCHEDULE_CHANGE = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)
WH_RESIZE = datetime(2026, 10, 6, 15, 0, tzinfo=UTC)
GPU_CREATED = datetime(2026, 10, 12, 14, 0, tzinfo=UTC)
GPU_LAST_USE = datetime(2026, 10, 20, 22, 0, tzinfo=UTC)
ENDPOINT_CREATED = datetime(2026, 10, 1, 16, 0, tzinfo=UTC)

prices = [
    ("STANDARD_ALL_PURPOSE_COMPUTE", "ALL_PURPOSE", 0.55),
    ("STANDARD_JOBS_COMPUTE", "JOBS", 0.15),
    ("PREMIUM_SERVERLESS_SQL_COMPUTE", "SQL", 0.70),
    ("PREMIUM_MODEL_SERVING", "MODEL_SERVING", 0.07),
    ("PREMIUM_SERVERLESS_INTERACTIVE_COMPUTE", "INTERACTIVE", 0.75),
]
price = {p[0]: p[2] for p in prices}
save(spark.createDataFrame(prices, "sku_name STRING, billing_origin_product STRING, list_price_usd_per_dbu DOUBLE"),
     "list_prices", ops_schema)

C_SHARED, C_GPU, C_ANALYST, C_DEV = "0905-141122-shared01", "1012-140317-dsgpu01", "0611-090455-analyst1", "0718-153012-dokafor1"
WH_EXEC = "a7c3e19b52d04f11"
J_PIPE, J_BACKFILL, J_FIN = 881204, 902117, 774530
EP_ETA = "eta-model-prod"

usage_rows = []


def add_usage(ts, sku, dbu, cluster_id=None, job_id=None, warehouse_id=None, endpoint=None, tags=None, run_as=None):
    if dbu <= 0:
        return
    usage_rows.append((
        f"r-{len(usage_rows):07d}", WS, sku, dict(prices_lookup[sku]), ts, ts + timedelta(hours=1), ts.date(),
        round(dbu, 4), "DBU", tags or {}, (cluster_id, str(job_id) if job_id else None, warehouse_id, endpoint), (run_as,)
    ))


prices_lookup = {p[0]: {"billing_origin_product": p[1]} for p in prices}

for ts in hours:
    n = 1.0 + 0.08 * (rng.random() - 0.5)
    # Shared all-purpose cluster that runs the tracking pipeline (and ad-hoc work)
    if ts < SCHEDULE_CHANGE:
        dbu = 36 + 6 * frac(ts, OPS_START, SCHEDULE_CHANGE)
    else:
        dbu = 64 + 66 * frac(ts, SCHEDULE_CHANGE, OPS_START + timedelta(days=91))
    add_usage(ts, "STANDARD_ALL_PURPOSE_COMPUTE", dbu * n, cluster_id=C_SHARED, run_as="dokafor@harbourline.example")

    # Exec dashboards serverless SQL warehouse
    if ts < WH_RESIZE:
        per_cluster, clusters = 12, (2 if (is_weekday(ts) and biz_hours(ts)) else 1)
    else:
        per_cluster = 24
        clusters = (3 + (1 if rng.random() < 0.35 else 0)) if (is_weekday(ts) and biz_hours(ts)) else 2
    add_usage(ts, "PREMIUM_SERVERLESS_SQL_COMPUTE", per_cluster * clusters * n, warehouse_id=WH_EXEC)

    # Data science GPU sandbox, auto-termination disabled
    if ts >= GPU_CREATED:
        add_usage(ts, "STANDARD_ALL_PURPOSE_COMPUTE", 26 * n, cluster_id=C_GPU, run_as="aokonkwo@harbourline.example")

    # Analyst shared cluster, auto-termination 240 min
    if is_weekday(ts) and (ts.hour >= 13 or ts.hour <= 3):
        add_usage(ts, "STANDARD_ALL_PURPOSE_COMPUTE", 28 * n, cluster_id=C_ANALYST, run_as="analytics-team")
    elif (ts - timedelta(days=1)).weekday() == 4 and ts.hour <= 3:
        add_usage(ts, "STANDARD_ALL_PURPOSE_COMPUTE", 28 * n, cluster_id=C_ANALYST, run_as="analytics-team")

    # Lead DE's personal dev cluster, auto-termination disabled
    add_usage(ts, "STANDARD_ALL_PURPOSE_COMPUTE", 11 * n, cluster_id=C_DEV, run_as="dokafor@harbourline.example")

    # Nightly full-history backfill job (job cluster), 02:00-08:00 UTC
    if 2 <= ts.hour < 8:
        add_usage(ts, "STANDARD_JOBS_COMPUTE", 185 * n, job_id=J_BACKFILL, cluster_id=f"job-{J_BACKFILL}-run",
                  run_as="jmendes@harbourline.example")

    # Finance reconciliation job (tagged)
    if ts.hour == 5:
        add_usage(ts, "STANDARD_JOBS_COMPUTE", 22 * n, job_id=J_FIN, cluster_id=f"job-{J_FIN}-run",
                  tags={"team": "finance", "cost_center": "FIN-210"}, run_as="svc-finance-etl")

    # ETA model serving endpoint (provisioned throughput, scale-to-zero off)
    if ts >= ENDPOINT_CREATED:
        add_usage(ts, "PREMIUM_MODEL_SERVING", 110 * n, endpoint=EP_ETA,
                  tags={"team": "data-science", "cost_center": "DS-330", "project": "eta-portal"})

    # Serverless notebooks, ad hoc
    if is_weekday(ts) and biz_hours(ts):
        add_usage(ts, "PREMIUM_SERVERLESS_INTERACTIVE_COMPUTE", 3.5 * n * rng.random() * 2)

usage_schema = T.StructType([
    T.StructField("record_id", T.StringType()),
    T.StructField("workspace_id", T.StringType()),
    T.StructField("sku_name", T.StringType()),
    T.StructField("product", T.MapType(T.StringType(), T.StringType())),
    T.StructField("usage_start_time", T.TimestampType()),
    T.StructField("usage_end_time", T.TimestampType()),
    T.StructField("usage_date", T.DateType()),
    T.StructField("usage_quantity", T.DoubleType()),
    T.StructField("usage_unit", T.StringType()),
    T.StructField("custom_tags", T.MapType(T.StringType(), T.StringType())),
    T.StructField("usage_metadata", T.StructType([
        T.StructField("cluster_id", T.StringType()),
        T.StructField("job_id", T.StringType()),
        T.StructField("warehouse_id", T.StringType()),
        T.StructField("endpoint_name", T.StringType()),
    ])),
    T.StructField("identity_metadata", T.StructType([T.StructField("run_as", T.StringType())])),
])
billing = (spark.createDataFrame(usage_rows, usage_schema)
           .withColumn("billing_origin_product", F.col("product")["billing_origin_product"]).drop("product"))
save(billing, "billing_usage", ops_schema)

# COMMAND ----------

def ts_(s):
    return datetime.fromisoformat(s).replace(tzinfo=UTC)


clusters = [
    (C_SHARED, "shared-etl-prod", "dokafor@harbourline.example", "UI", "r5d.4xlarge", "r5d.4xlarge", 4, 16, None, 120,
     "14.3.x-scala2.12", None, "NONE", {}, ts_("2026-06-12 09:31:00"), None),
    (C_GPU, "ds-sandbox-gpu", "aokonkwo@harbourline.example", "UI", "g5.12xlarge", "g5.12xlarge", None, None, 2, 0,
     "15.4.x-gpu-ml-scala2.12", None, "SINGLE_USER", {}, GPU_CREATED, None),
    (C_ANALYST, "analyst-shared", "mchen@harbourline.example", "UI", "m5d.2xlarge", "m5d.2xlarge", 2, 8, None, 240,
     "15.4.x-scala2.12", None, "USER_ISOLATION", {}, ts_("2026-06-11 09:04:00"), None),
    (C_DEV, "dan-dev", "dokafor@harbourline.example", "UI", "m5d.2xlarge", "m5d.2xlarge", None, None, 2, 0,
     "14.3.x-scala2.12", None, "SINGLE_USER", {}, ts_("2026-07-18 15:30:00"), None),
    (f"job-{J_BACKFILL}-run", "job-902117-cluster", "jmendes@harbourline.example", "JOB", "i3.8xlarge", "i3.8xlarge", None, None, 10, 0,
     "13.3.x-scala2.12", None, "NONE", {}, ts_("2026-08-03 02:00:00"), None),
    (f"job-{J_FIN}-run", "job-774530-cluster", "svc-finance-etl", "JOB", "m5d.xlarge", "m5d.xlarge", None, None, 4, 0,
     "15.4.x-scala2.12", None, "SINGLE_USER", {"team": "finance", "cost_center": "FIN-210"}, ts_("2026-07-02 05:00:00"), None),
]
clusters_df = spark.createDataFrame(clusters, """
    cluster_id STRING, cluster_name STRING, owned_by STRING, cluster_source STRING, worker_node_type STRING,
    driver_node_type STRING, min_autoscale_workers INT, max_autoscale_workers INT, worker_count INT,
    auto_termination_minutes INT, dbr_version STRING, policy_id STRING, data_security_mode STRING,
    tags MAP<STRING,STRING>, create_time TIMESTAMP, delete_time TIMESTAMP""")
save(clusters_df, "clusters", ops_schema)

warehouses = [
    (WH_EXEC, "exec-dashboards", "PRO", True, "Small", 1, 4, 120, {}, ts_("2026-08-20 16:00:00"), "mchen@harbourline.example"),
    (WH_EXEC, "exec-dashboards", "PRO", True, "Medium", 2, 6, 120, {}, WH_RESIZE, "dokafor@harbourline.example"),
]
save(spark.createDataFrame(warehouses, """
    warehouse_id STRING, warehouse_name STRING, warehouse_type STRING, serverless BOOLEAN, warehouse_size STRING,
    min_clusters INT, max_clusters INT, auto_stop_minutes INT, tags MAP<STRING,STRING>, change_time TIMESTAMP,
    changed_by STRING"""), "warehouses", ops_schema)

jobs = [
    (J_PIPE, "hl_tracking_pipeline", "dokafor@harbourline.example", "dokafor@harbourline.example", "0 0 * * * ?",
     "UTC", "UNPAUSED", "EXISTING_ALL_PURPOSE_CLUSTER", C_SHARED, 1, {}, ts_("2026-08-28 11:02:00")),
    (J_PIPE, "hl_tracking_pipeline", "dokafor@harbourline.example", "dokafor@harbourline.example", "0 0/15 * * * ?",
     "UTC", "UNPAUSED", "EXISTING_ALL_PURPOSE_CLUSTER", C_SHARED, 1, {}, SCHEDULE_CHANGE),
    (J_BACKFILL, "tmp_backfill_full_history_v2", "jmendes@harbourline.example", "jmendes@harbourline.example",
     "0 0 2 * * ?", "UTC", "UNPAUSED", "JOB_CLUSTER", None, 1, {}, ts_("2026-08-03 01:40:00")),
    (J_FIN, "finance_recon_nightly", "svc-finance-etl", "svc-finance-etl", "0 0 5 * * ?", "UTC", "UNPAUSED",
     "JOB_CLUSTER", None, 1, {"team": "finance", "cost_center": "FIN-210"}, ts_("2026-07-02 04:55:00")),
]
save(spark.createDataFrame(jobs, """
    job_id LONG, name STRING, creator_user_name STRING, run_as STRING, schedule_quartz_cron STRING, timezone STRING,
    pause_status STRING, compute_type STRING, existing_cluster_id STRING, max_concurrent_runs INT,
    tags MAP<STRING,STRING>, change_time TIMESTAMP"""), "jobs", ops_schema)

users = [
    ("dokafor@harbourline.example", "Dan Okafor", "Data Engineering", True),
    ("aokonkwo@harbourline.example", "Ada Okonkwo", "Data Science", True),
    ("mchen@harbourline.example", "Mei Chen", "Analytics", True),
    ("jmendes@harbourline.example", "Joao Mendes", "Data Engineering (contractor)", False),
    ("erossi@harbourline.example", "Elena Rossi", "Platform & Security", True),
]
save(spark.createDataFrame(users, "user_email STRING, display_name STRING, department STRING, active BOOLEAN"),
     "workspace_users", ops_schema)

# COMMAND ----------

# Job run timeline (simulated with max_concurrent_runs = 1: a trigger that fires while a run is active is skipped)
runs = []
run_id = 50_000_000
OPS_END = OPS_START + timedelta(days=91)

t = OPS_START
busy_until = OPS_START
while t < OPS_END:
    step = timedelta(hours=1) if t < SCHEDULE_CHANGE else timedelta(minutes=15)
    run_id += 1
    if t < busy_until:
        runs.append((J_PIPE, run_id, t, t, "SKIPPED", "CRON", "MAX_CONCURRENT_RUNS_REACHED"))
    else:
        base_min = 6.5 + 12.0 * frac(t, OPS_START, OPS_END)
        dur = timedelta(minutes=max(3.0, rng.gauss(base_min, 1.6)))
        failed = rng.random() < 0.015
        runs.append((J_PIPE, run_id, t, t + dur, "FAILED" if failed else "SUCCEEDED", "CRON",
                     "DRIVER_ERROR" if failed else "SUCCESS"))
        busy_until = t + dur
    t += step

for d in range(91):
    day = OPS_START + timedelta(days=d)
    run_id += 1
    s = day + timedelta(hours=2, minutes=rng.randint(0, 3))
    runs.append((J_BACKFILL, run_id, s, s + timedelta(minutes=rng.randint(345, 372)), "SUCCEEDED", "CRON", "SUCCESS"))
    run_id += 1
    s = day + timedelta(hours=5, minutes=rng.randint(0, 2))
    runs.append((J_FIN, run_id, s, s + timedelta(minutes=rng.randint(38, 55)), "SUCCEEDED", "CRON", "SUCCESS"))

save(spark.createDataFrame(runs, """
    job_id LONG, run_id LONG, period_start_time TIMESTAMP, period_end_time TIMESTAMP, result_state STRING,
    trigger_type STRING, termination_code STRING"""), "job_run_timeline", ops_schema)

# COMMAND ----------

# Node utilisation (hourly averages)
nodes = []
for ts in hours:
    if ts >= OPS_START:
        nodes.append((C_SHARED, ts, round(38 + 22 * rng.random(), 1), round(55 + 20 * rng.random(), 1), None))
        nodes.append((C_DEV, ts, round(1 + 3 * rng.random(), 1), round(18 + 6 * rng.random(), 1), None))
    if ts >= GPU_CREATED:
        active = ts <= GPU_LAST_USE and is_weekday(ts) and biz_hours(ts)
        nodes.append((C_GPU, ts, round((25 + 30 * rng.random()) if active else (0.4 + rng.random()), 1),
                      round((40 + 20 * rng.random()) if active else 9.0, 1),
                      round((60 + 30 * rng.random()) if active else 0.0, 1)))
    if is_weekday(ts) and (ts.hour >= 13 or ts.hour <= 3):
        busy = biz_hours(ts)
        nodes.append((C_ANALYST, ts, round((15 + 25 * rng.random()) if busy else (0.5 + rng.random()), 1),
                      round(30 + 10 * rng.random(), 1), None))
save(spark.createDataFrame(nodes, "cluster_id STRING, start_time TIMESTAMP, avg_cpu_percent DOUBLE, "
                                  "avg_mem_percent DOUBLE, avg_gpu_percent DOUBLE"), "node_timeline", ops_schema)

# COMMAND ----------

# Query history on the exec-dashboards warehouse
dash_queries = [
    ("q_latest_events", "SELECT * FROM hl_prod.silver.tracking_events ORDER BY event_ts DESC LIMIT 1000", 9000, 6.0e9),
    ("q_ontime_by_carrier", "SELECT carrier_name, AVG(CASE WHEN on_time THEN 1 ELSE 0 END) AS on_time_pct FROM hl_prod.gold.delivery_performance GROUP BY carrier_name", 2500, 4.0e8),
    ("q_ontime_trend", "SELECT DATE(delivered_ts) d, COUNT_IF(LOWER(status) LIKE '%deliver%' AND delivered_ts <= promised_delivery_ts + INTERVAL 1 DAY) / COUNT_IF(LOWER(status) LIKE '%deliver%') FROM hl_prod.silver.tracking_events GROUP BY 1 ORDER BY 1", 14000, 6.0e9),
    ("q_in_transit_latest", "SELECT e.* FROM hl_prod.silver.tracking_events e WHERE e.event_ts = (SELECT MAX(event_ts) FROM hl_prod.silver.tracking_events x WHERE x.shipment_id = e.shipment_id) AND e.status <> 'DELIVERED'", 31000, 1.2e10),
    ("q_revenue_by_customer", "SELECT c.customer_name, SUM(s.freight_charge_usd) FROM hl_prod.silver.shipments s JOIN hl_prod.silver.customers c ON s.customer_id = c.customer_id GROUP BY 1 ORDER BY 2 DESC", 7000, 2.5e9),
    ("q_customer_kpis", "SELECT * FROM hl_prod.gold.customer_daily_kpis", 11000, 3.1e9),
]
dq = spark.createDataFrame(dash_queries, "qkey STRING, statement_text STRING, base_ms INT, base_bytes DOUBLE")
slots = 91 * 288
resize_slot = int((WH_RESIZE - OPS_START).total_seconds() // 300)
qh_dash = (
    spark.range(slots).withColumnRenamed("id", "slot").crossJoin(F.broadcast(dq))
    .withColumn("growth", F.lit(1.0) + F.lit(0.9) * F.col("slot") / F.lit(slots))
    .withColumn("size_factor", F.when(F.col("slot") < resize_slot, F.lit(2.1)).otherwise(F.lit(1.0)))
    .withColumn("start_s", F.lit(int(OPS_START.timestamp())) + F.col("slot") * 300 + F.floor(u(F.concat_ws("-", "slot", "qkey"), 20) * 20))
    .withColumn("dur_ms", F.floor(F.col("base_ms") * F.col("growth") * F.col("size_factor") * (F.lit(0.7) + F.lit(0.6) * u(F.concat_ws("-", "slot", "qkey"), 21))).cast("long"))
    .select(
        F.concat_ws("-", F.lit("01f0"), F.col("slot").cast("string"), "qkey").alias("statement_id"),
        F.lit(WH_EXEC).alias("warehouse_id"),
        F.lit("sp-exec-dashboard-refresh").alias("executed_by"),
        "statement_text",
        F.timestamp_seconds("start_s").alias("start_time"),
        F.timestamp_seconds(F.col("start_s") + F.col("dur_ms") / 1000).alias("end_time"),
        F.col("dur_ms").alias("total_duration_ms"),
        F.floor(F.col("base_bytes") * F.col("growth")).cast("long").alias("read_bytes"),
        F.lit(False).alias("from_result_cache"),
        F.lit("FINISHED").alias("execution_status"),
        F.lit("Databricks SQL Dashboard").alias("client_application"),
        F.lit("01ef7c2a9d5e1b3f").alias("query_source_dashboard_id"),
    )
)

adhoc = []
analysts = ["mchen@harbourline.example", "kpatel@harbourline.example", "lgarcia@harbourline.example",
            "tnguyen@harbourline.example", "rbrooks@harbourline.example"]
for d in range(91):
    day = OPS_START + timedelta(days=d)
    if day.weekday() >= 5:
        continue
    for _ in range(rng.randint(120, 220)):
        s = day + timedelta(hours=13 + 10 * rng.random())
        dur = int(rng.lognormvariate(8.0, 1.1))
        adhoc.append((f"01f0-adhoc-{len(adhoc)}", WH_EXEC, rng.choice(analysts),
                      rng.choice(["SELECT ... FROM hl_prod.gold.delivery_performance WHERE ...",
                                  "SELECT ... FROM hl_prod.silver.shipments WHERE pickup_ts >= ...",
                                  "SELECT ... FROM hl_prod.silver.tracking_events WHERE shipment_id = ...",
                                  "DESCRIBE TABLE ...", "SELECT ... FROM hl_prod.finance.invoices ..."]),
                      s, s + timedelta(milliseconds=dur), dur, int(rng.lognormvariate(19, 1.3)), rng.random() < 0.2,
                      "FINISHED" if rng.random() > 0.03 else "FAILED", "Databricks SQL Editor", None))
QH_SCHEMA = ("statement_id STRING, warehouse_id STRING, executed_by STRING, statement_text STRING, "
             "start_time TIMESTAMP, end_time TIMESTAMP, total_duration_ms LONG, read_bytes LONG, "
             "from_result_cache BOOLEAN, execution_status STRING, client_application STRING, "
             "query_source_dashboard_id STRING")
adhoc_df = spark.createDataFrame(adhoc, QH_SCHEMA)
save(qh_dash.unionByName(adhoc_df), "query_history", ops_schema)

# COMMAND ----------

# Dashboard view events (from system.access.audit)
viewers = ["pshah", "mfeld", "kmensah", "dokafor", "mchen", "kpatel", "lgarcia", "rbrooks", "sali", "bwright",
           "hlee", "jfoster", "cvaldez", "nharris", "ozhang", "pkim", "tbell", "wross"]
views = []
for d in range(91):
    day = OPS_START + timedelta(days=d)
    k = rng.randint(18, 42) if day.weekday() < 5 else rng.randint(0, 3)
    for _ in range(k):
        h = 13 + 10 * rng.random() if day.weekday() < 5 else 15 + 4 * rng.random()
        views.append((day + timedelta(hours=h), f"{rng.choice(viewers)}@harbourline.example", "dashboards",
                      "getPublishedDashboard", "01ef7c2a9d5e1b3f"))
save(spark.createDataFrame(views, "event_time TIMESTAMP, user_email STRING, service_name STRING, action_name STRING, "
                                  "dashboard_id STRING"), "audit_dashboard_views", ops_schema)

# COMMAND ----------

# MAGIC %md ## Done
# MAGIC Next: run the `hl_tracking_pipeline` job once to build bronze, silver and gold in your replica.

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {catalog}.{schema}"))
display(spark.sql(f"SHOW TABLES IN {catalog}.{ops_schema}"))
