# Setup

Allow about 15 minutes. Setup time counts against your 4 hours.

## Prerequisites

* A Databricks **Free Edition** workspace (https://www.databricks.com/learn/free-edition).
* Either the Databricks CLI on your machine (recommended), or the workspace UI with a Git folder.

## Option A: Databricks CLI

1. Install or upgrade the CLI (bundles need a recent version):
   ```bash
   brew tap databricks/tap && brew install databricks     # macOS
   # or: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
   databricks --version
   ```
2. Authenticate to your workspace:
   ```bash
   databricks auth login --host https://<your-workspace>.cloud.databricks.com
   ```
3. From this folder (`mock-interviews/harbourline-freight`), validate and deploy:
   ```bash
   databricks bundle validate
   databricks bundle deploy
   ```
4. Build the data. This takes a few minutes on serverless:
   ```bash
   databricks bundle run hl_00_generate_scaffold_data
   ```
5. Run the customer's pipeline once to build bronze, silver and gold:
   ```bash
   databricks bundle run hl_tracking_pipeline
   ```

If your catalog is not called `workspace`, add `--var catalog=<name>` to the deploy command.

## Option B: Workspace UI

1. In your workspace, go to **Workspace → Create → Git folder** and clone this repository.
2. Open `mock-interviews/harbourline-freight`, then open the bundle from `databricks.yml` and click **Deploy**.
3. Under **Jobs & Pipelines**, run `hl_00_generate_scaffold_data`, then `hl_tracking_pipeline`.

You can also open the notebooks under `src/` and run them directly. Set the widgets to your catalog and schema.

## What you should see afterwards

* `workspace.harbourline`: `carriers`, `customers`, `lanes`, `shipments`, `invoices`, `bronze_tracking_events`, `silver_tracking_events`, `gold_delivery_performance`, `gold_shipment_latest_status`, `gold_customer_daily_kpis`, and the volume `landing`.
* `workspace.harbourline_ops`: `billing_usage`, `list_prices`, `clusters`, `warehouses`, `node_timeline`, `jobs`, `job_run_timeline`, `query_history`, `audit_dashboard_views`, `workspace_users`.

## Notes

* Development-mode deploys prefix job names with `[dev <your name>]` and pause schedules. Leave the pipeline schedule paused, or it will use up your Free Edition quota.
* The generator is deterministic. Re-running it rebuilds the same data.
* To remove everything: `databricks bundle destroy`, then drop the two schemas.
