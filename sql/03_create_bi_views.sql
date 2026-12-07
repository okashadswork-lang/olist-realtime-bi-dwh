-- ============================================================================
-- 03_create_bi_views.sql
-- Unified Real-Time BI Views, Balanced Scorecard, Hourly Trend & Reconciliation
-- ============================================================================

USE olist_rt_dwh;

-- ----------------------------------------------------------------------------
-- 1. Unified Live Orders View (ERDC Pattern: Historical + Delta Overlay UNION Today)
--    Analysts query fact_orders_historical directly with zero lock contention;
--    Operations & Finance query vw_orders_live for <= 5 min fresh unified data.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_orders_live AS
SELECT
    h.order_id,
    h.customer_id,
    h.customer_sk,
    h.purchase_date_key,
    COALESCE(d.latest_status, h.order_status) AS order_status,
    h.order_purchase_timestamp,
    COALESCE(d.order_approved_at, h.order_approved_at) AS order_approved_at,
    COALESCE(d.order_delivered_carrier_date, h.order_delivered_carrier_date) AS order_delivered_carrier_date,
    COALESCE(d.order_delivered_customer_date, h.order_delivered_customer_date) AS order_delivered_customer_date,
    h.order_estimated_delivery_date,
    h.item_count,
    h.gross_merchandise_value,
    h.freight_value,
    h.payment_total,
    h.payment_count,
    h.primary_payment_type,
    h.is_returning_customer,
    'HISTORICAL' AS data_partition
FROM fact_orders_historical h
LEFT JOIN rt_order_events_delta d
       ON h.order_id = d.order_id
      AND d.merged_to_historical = 0

UNION ALL

SELECT
    t.order_id,
    t.customer_id,
    t.customer_sk,
    t.purchase_date_key,
    t.order_status,
    t.order_purchase_timestamp,
    t.order_approved_at,
    t.order_delivered_carrier_date,
    t.order_delivered_customer_date,
    t.order_estimated_delivery_date,
    t.item_count,
    t.gross_merchandise_value,
    t.freight_value,
    t.payment_total,
    t.payment_count,
    t.primary_payment_type,
    t.is_returning_customer,
    'REALTIME_TODAY' AS data_partition
FROM rt_orders_today t;

-- ----------------------------------------------------------------------------
-- 2. Balanced Scorecard Live KPI View (R5)
--    Computes all 5 KPIs for 2018-08-07 against kpi_targets with Green/Amber/Red.
--    Note: GMV = item price + freight (total merchandise order value);
--          AOV = GMV / loaded orders today.
--    Thresholds:
--      higher_is_better: GREEN >= 100% of target | AMBER >= 90% | RED < 90%
--      lower_is_better : GREEN <= 100% of target | AMBER <= 125% | RED > 125%
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_kpi_live_scorecard AS
WITH today_financial AS (
    SELECT
        ROUND(SUM(gross_merchandise_value + freight_value), 2) AS daily_gmv,
        ROUND(AVG(gross_merchandise_value + freight_value), 2) AS avg_order_value,
        ROUND(100.0 * SUM(is_returning_customer) / NULLIF(COUNT(*), 0), 2) AS returning_customer_pct
    FROM rt_orders_today
),
today_deliveries AS (
    SELECT
        ROUND(
            100.0 * SUM(CASE WHEN order_delivered_customer_date > order_estimated_delivery_date THEN 1 ELSE 0 END)
            / NULLIF(COUNT(*), 0),
            2
        ) AS late_delivery_pct
    FROM vw_orders_live
    WHERE DATE(order_delivered_customer_date) = '2018-08-07'
),
approval_durations AS (
    SELECT
        TIMESTAMPDIFF(SECOND, order_purchase_timestamp, order_approved_at) / 3600.0 AS approval_hours,
        ROW_NUMBER() OVER (ORDER BY TIMESTAMPDIFF(SECOND, order_purchase_timestamp, order_approved_at)) AS rn,
        COUNT(*) OVER () AS total_cnt
    FROM vw_orders_live
    WHERE DATE(order_approved_at) = '2018-08-07'
      AND order_approved_at >= order_purchase_timestamp
),
today_median_approval AS (
    SELECT ROUND(AVG(approval_hours), 4) AS median_approval_hours
    FROM approval_durations
    WHERE rn IN (FLOOR((total_cnt + 1) / 2), CEIL((total_cnt + 1) / 2))
),
actuals AS (
    SELECT 'Daily gross merchandise value' AS kpi_name, daily_gmv AS actual_value FROM today_financial
    UNION ALL
    SELECT 'Average order value', avg_order_value FROM today_financial
    UNION ALL
    SELECT 'Share of deliveries arriving after the estimated date', late_delivery_pct FROM today_deliveries
    UNION ALL
    SELECT 'Median time from purchase to approval', median_approval_hours FROM today_median_approval
    UNION ALL
    SELECT 'Share of orders from returning customers', returning_customer_pct FROM today_financial
)
SELECT
    kt.kpi_name,
    kt.perspective,
    ROUND(a.actual_value, 4) AS actual_value,
    ROUND(kt.target_value, 4) AS target_value,
    kt.unit,
    kt.direction,
    ROUND(a.actual_value - kt.target_value, 4) AS variance_from_target,
    CASE
        WHEN kt.direction = 'higher_is_better' THEN
            CASE
                WHEN a.actual_value >= kt.target_value THEN 'GREEN'
                WHEN a.actual_value >= kt.target_value * 0.90 THEN 'AMBER'
                ELSE 'RED'
            END
        ELSE
            CASE
                WHEN a.actual_value <= kt.target_value THEN 'GREEN'
                WHEN a.actual_value <= kt.target_value * 1.25 THEN 'AMBER'
                ELSE 'RED'
            END
    END AS status
FROM kpi_targets kt
JOIN actuals a ON kt.kpi_name = a.kpi_name;

-- ----------------------------------------------------------------------------
-- 3. Hourly Trend: Tuesday 2018-08-07 vs Average of Previous 3 Tuesdays (R5)
--    Previous 3 Tuesdays: 2018-07-17, 2018-07-24, 2018-07-31
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_hourly_trend_vs_tuesdays AS
WITH RECURSIVE hours AS (
    SELECT 0 AS hour_of_day
    UNION ALL
    SELECT hour_of_day + 1 FROM hours WHERE hour_of_day < 23
),
today_hourly AS (
    SELECT
        HOUR(order_purchase_timestamp) AS hour_of_day,
        COUNT(*) AS today_orders,
        ROUND(SUM(gross_merchandise_value + freight_value), 2) AS today_gmv
    FROM rt_orders_today
    GROUP BY HOUR(order_purchase_timestamp)
),
prev3_tuesdays_hourly AS (
    SELECT
        HOUR(order_purchase_timestamp) AS hour_of_day,
        ROUND(COUNT(*) / 3.0, 2) AS avg_prev3_tuesdays_orders,
        ROUND(SUM(gross_merchandise_value + freight_value) / 3.0, 2) AS avg_prev3_tuesdays_gmv
    FROM fact_orders_historical
    WHERE purchase_date_key IN (20180717, 20180724, 20180731)
    GROUP BY HOUR(order_purchase_timestamp)
)
SELECT
    h.hour_of_day,
    COALESCE(t.today_orders, 0) AS today_orders,
    COALESCE(p.avg_prev3_tuesdays_orders, 0.00) AS avg_prev3_tuesdays_orders,
    ROUND(COALESCE(t.today_orders, 0) - COALESCE(p.avg_prev3_tuesdays_orders, 0), 2) AS orders_delta,
    COALESCE(t.today_gmv, 0.00) AS today_gmv,
    COALESCE(p.avg_prev3_tuesdays_gmv, 0.00) AS avg_prev3_tuesdays_gmv,
    ROUND(COALESCE(t.today_gmv, 0) - COALESCE(p.avg_prev3_tuesdays_gmv, 0), 2) AS gmv_delta
FROM hours h
LEFT JOIN today_hourly t ON h.hour_of_day = t.hour_of_day
LEFT JOIN prev3_tuesdays_hourly p ON h.hour_of_day = p.hour_of_day
ORDER BY h.hour_of_day;

-- ----------------------------------------------------------------------------
-- 4. Data Quality Reconciliation View (R4, C4)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dq_reconciliation AS
SELECT
    COUNT(*) AS total_stream_events,
    SUM(CASE WHEN disposition = 'LOADED' THEN 1 ELSE 0 END) AS loaded_events,
    SUM(CASE WHEN disposition = 'REJECTED' THEN 1 ELSE 0 END) AS rejected_events,
    SUM(CASE WHEN disposition = 'QUARANTINED' THEN 1 ELSE 0 END) AS quarantined_events,
    COUNT(*) - (
        SUM(CASE WHEN disposition = 'LOADED' THEN 1 ELSE 0 END) +
        SUM(CASE WHEN disposition = 'REJECTED' THEN 1 ELSE 0 END) +
        SUM(CASE WHEN disposition = 'QUARANTINED' THEN 1 ELSE 0 END)
    ) AS unexplained_difference,
    ROUND(AVG(simulated_lag_sec), 2) AS avg_simulated_lag_sec,
    ROUND(MAX(simulated_lag_sec), 2) AS max_simulated_lag_sec
FROM dq_event_audit;

-- ----------------------------------------------------------------------------
-- 5. Risk Alerts Summary View (R6, C5)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_risk_alerts_summary AS
SELECT
    alert_type,
    COUNT(*) AS total_alerts,
    COUNT(DISTINCT order_id) AS distinct_orders_alerted,
    SUM(CASE WHEN severity = 'HIGH' THEN 1 ELSE 0 END) AS high_severity_count,
    SUM(CASE WHEN severity = 'MEDIUM' THEN 1 ELSE 0 END) AS medium_severity_count
FROM rt_risk_alerts
GROUP BY alert_type;
