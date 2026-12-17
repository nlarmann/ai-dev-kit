# Ops snapshot: data dictionary

Elena Rossi's team exported these from Harbourline's **production** workspace (workspace_id `4417203389216650`), covering **1 Sep to 30 Nov 2026**. The bundle loads them into `<catalog>.harbourline_ops` (default `workspace.harbourline_ops`).

Their shapes are simplified versions of the Databricks system tables named in brackets. All timestamps are UTC.

| Table | Grain | Key columns |
|---|---|---|
| `billing_usage` (`system.billing.usage`) | One row per resource per hour | `usage_start_time`, `usage_end_time`, `usage_date`, `sku_name`, `billing_origin_product`, `usage_quantity` (DBUs), `custom_tags` (map), `usage_metadata` (struct: `cluster_id`, `job_id`, `warehouse_id`, `endpoint_name`), `identity_metadata.run_as` |
| `list_prices` (`system.billing.list_prices`) | One row per SKU | `sku_name`, `list_price_usd_per_dbu` (Harbourline's contracted rate) |
| `clusters` (`system.compute.clusters`) | One row per cluster (current config) | `cluster_id`, `cluster_name`, `owned_by`, `cluster_source` (UI or JOB), node types, autoscale or fixed workers, `auto_termination_minutes` (0 = never), `policy_id`, `data_security_mode`, `tags`, `create_time` |
| `warehouses` (`system.compute.warehouses`) | One row per configuration change | `warehouse_id`, `warehouse_name`, `warehouse_size`, `min_clusters`, `max_clusters`, `auto_stop_minutes`, `change_time`, `changed_by` |
| `node_timeline` (`system.compute.node_timeline`) | One row per cluster per hour (averaged across nodes) | `cluster_id`, `start_time`, `avg_cpu_percent`, `avg_mem_percent`, `avg_gpu_percent` |
| `jobs` (`system.lakeflow.jobs`) | One row per job configuration change | `job_id`, `name`, `creator_user_name`, `run_as`, `schedule_quartz_cron`, `pause_status`, `compute_type`, `existing_cluster_id`, `max_concurrent_runs`, `tags`, `change_time` |
| `job_run_timeline` (`system.lakeflow.job_run_timeline`) | One row per job run (or skipped trigger) | `job_id`, `run_id`, `period_start_time`, `period_end_time`, `result_state` (SUCCEEDED, FAILED, SKIPPED), `termination_code` |
| `query_history` (`system.query.history`) | One row per statement on the `exec-dashboards` warehouse | `statement_id`, `executed_by`, `statement_text`, `start_time`, `end_time`, `total_duration_ms`, `read_bytes`, `from_result_cache`, `execution_status`, `client_application`, `query_source_dashboard_id` |
| `audit_dashboard_views` (`system.access.audit`, filtered) | One row per dashboard view by a person | `event_time`, `user_email`, `action_name`, `dashboard_id` |
| `workspace_users` | One row per user referenced above | `user_email`, `display_name`, `department`, `active` |

## Notes from Elena's team

* All-purpose cluster usage is billed to the cluster, not to the job or notebook that ran on it.
* Query text for ad-hoc SQL editor queries has been truncated for privacy.
* The exec dashboard's id is `01ef7c2a9d5e1b3f`.
* Job clusters appear in `billing_usage` with `cluster_id` values like `job-<job_id>-run`.

## Your own workspace

Any system tables you can query in your Free Edition workspace (for example `system.billing.usage`) describe **your** replica, not Harbourline's production workspace.
