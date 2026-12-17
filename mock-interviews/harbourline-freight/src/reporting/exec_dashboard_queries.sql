-- Harbourline "Exec Ops Overview" dashboard (dashboard_id 01ef7c2a9d5e1b3f)
-- Exported from production on 2026-12-01. Six datasets, auto-refresh every 5 minutes on warehouse "exec-dashboards".
-- Table names below are rewritten to point at the replica (workspace.harbourline.*). In production they live in hl_prod.silver / hl_prod.gold.

-- Tile 1: Latest carrier events
SELECT * FROM workspace.harbourline.silver_tracking_events ORDER BY event_ts DESC LIMIT 1000;

-- Tile 2: On-time % by carrier
SELECT carrier_name, AVG(CASE WHEN on_time THEN 1 ELSE 0 END) AS on_time_pct
FROM workspace.harbourline.gold_delivery_performance
GROUP BY carrier_name;

-- Tile 3: On-time trend (daily)
SELECT DATE(event_ts) AS d,
       COUNT_IF(LOWER(status) LIKE '%deliver%' AND event_ts <= promised_delivery_ts + INTERVAL 1 DAY)
         / COUNT_IF(LOWER(status) LIKE '%deliver%') AS on_time_pct
FROM workspace.harbourline.silver_tracking_events
GROUP BY 1 ORDER BY 1;

-- Tile 4: In-transit board (latest status per shipment)
SELECT e.*
FROM workspace.harbourline.silver_tracking_events e
WHERE e.event_ts = (SELECT MAX(event_ts) FROM workspace.harbourline.silver_tracking_events x WHERE x.shipment_id = e.shipment_id)
  AND e.status <> 'DELIVERED';

-- Tile 5: Revenue by customer
SELECT c.customer_name, SUM(s.freight_charge_usd) AS revenue_usd
FROM workspace.harbourline.shipments s
JOIN workspace.harbourline.customers c ON s.customer_id = c.customer_id
GROUP BY 1 ORDER BY 2 DESC;

-- Tile 6: Customer health grid
SELECT * FROM workspace.harbourline.gold_customer_daily_kpis;
