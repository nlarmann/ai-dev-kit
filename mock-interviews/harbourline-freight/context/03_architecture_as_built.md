# Current architecture (as built)

*Written by Dan Okafor for the M2 and M3 sign-off, last updated 30 Oct 2026. Reproduced as provided.*

## Sources

| Source | How it arrives | Volume |
|---|---|---|
| Carrier tracking APIs (40 carriers, 3 payload styles) | A Harbourline integration service pulls each carrier API and drops JSON files into the UC volume `hl_prod.landing.raw/tracking_events/dt=YYYY-MM-DD/`. Carriers re-send events when their API retries. | About 250k events a month and growing |
| Shipments, customers, carriers, lanes | Nightly extract from the TMS (SQL Server) by the integration service into `hl_prod.silver.*`. To be replaced by Lakeflow Connect in M4. | About 25k new shipments a month |
| Invoices | Nightly `finance_recon_nightly` job from the ERP export into `hl_prod.finance.invoices` | |

## Pipeline: `hl_tracking_pipeline` (job 881204)

* **Schedule:** every 15 minutes, set on 22 Sep to meet the portal freshness requirement (previously hourly). `max_concurrent_runs = 1`.
* **Compute:** existing all-purpose cluster `shared-etl-prod` (r5d.4xlarge, autoscale 4–16 workers, auto-terminate after 120 minutes, no-isolation shared). We chose a shared all-purpose cluster so the team can also use it for debugging, and to avoid cluster start-up time on every run.
* **Tasks:**
  1. `01_bronze_tracking_events`: reads all landing files and writes `bronze.tracking_events` (overwrite). We read the whole landing folder so that late-arriving carrier files are never missed.
  2. `02_silver_tracking_events`: normalises carrier status codes, parses timestamps, removes duplicates, enriches with shipment and carrier attributes, and writes `silver.tracking_events` (overwrite).
  3. `03_gold_reporting`: builds `gold.delivery_performance`, `gold.shipment_latest_status` and `gold.customer_daily_kpis` (overwrite).
* Average runtime was about 7 minutes in September; it is longer now with more data.

The replica in this bundle is the same code. Table names are flattened into one schema: `bronze_tracking_events`, `silver_tracking_events`, `gold_*`.

## Executive dashboard: "Exec Ops Overview"

* AI/BI dashboard with six tiles (SQL in `src/reporting/exec_dashboard_queries.sql`).
* Runs on the serverless SQL warehouse `exec-dashboards`. Upsized from Small to **Medium** on 6 Oct with min 2 / max 6 clusters, because executives reported tiles timing out. Auto-stop is 120 minutes.
* Auto-refresh every 5 minutes so the in-transit board stays current.
* **On-time definition:** delivered within the promised timestamp plus a 1-day grace period for late carrier scans, as agreed with the Ops team lead in September.

## Other workloads in the workspace

| Workload | Owner | Notes |
|---|---|---|
| `ds-sandbox-gpu` cluster | Data Science (Ada) | GPU cluster for ETA model training. Created 12 Oct. |
| `eta-model-prod` serving endpoint | Data Science | ETA model for the portal. Provisioned throughput, deployed 1 Oct. |
| `analyst-shared` cluster | Analytics (Mei) | Ad-hoc analysis. |
| `dan-dev` cluster | Data Engineering | My dev cluster. |
| `tmp_backfill_full_history_v2` job | Northgate (Joao) | Built in August to backfill history. Not sure it is still needed; Joao left in October. |
| `finance_recon_nightly` job | Finance IT | Tagged for Finance chargeback. |

## Known issues / backlog

* Dashboard occasionally slow in the mornings.
* Some carriers send status codes we map to `UNKNOWN`. Need to review.
* Want to move to Lakeflow Declarative Pipelines "at some point".
* No cost tags on most resources yet.
