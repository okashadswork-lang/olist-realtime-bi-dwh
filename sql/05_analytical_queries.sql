-- ============================================================================
-- 05_analytical_queries.sql
-- Verification & BI Analytical Queries for Viva / Demo
-- ============================================================================

USE olist_rt_dwh;

-- Q1. Balanced Scorecard (R5)
SELECT * FROM vw_kpi_live_scorecard;

-- Q2. Hourly Trend vs Previous 3 Tuesdays (R5)
SELECT * FROM vw_hourly_trend_vs_tuesdays;

-- Q3. Data Quality Reconciliation & Constraint C4 Proof (R4, C4)
SELECT * FROM vw_dq_reconciliation;

SELECT disposition, reason_code, COUNT(*) AS event_count
FROM dq_event_audit
GROUP BY disposition, reason_code
ORDER BY disposition, event_count DESC;

-- Q4. Risk Alerts & Constraint C5 Budget Proof (R6, C5)
SELECT * FROM vw_risk_alerts_summary;

SELECT
    (SELECT COUNT(DISTINCT order_id) FROM rt_risk_alerts) AS distinct_alerted_orders,
    (SELECT COUNT(*) FROM dq_event_audit WHERE event_type = 'PURCHASE') AS total_today_purchase_events,
    ROUND(
        100.0 * (SELECT COUNT(DISTINCT order_id) FROM rt_risk_alerts)
        / NULLIF((SELECT COUNT(*) FROM dq_event_audit WHERE event_type = 'PURCHASE'), 0),
        2
    ) AS alert_budget_pct_of_today_orders;

-- Q5. Top 10 English Product Categories Today by GMV (R1, R3)
SELECT
    category_en,
    COUNT(DISTINCT order_id) AS orders_count,
    COUNT(*) AS items_sold,
    ROUND(SUM(price + freight_value), 2) AS total_gmv_brl
FROM rt_order_items_today
GROUP BY category_en
ORDER BY total_gmv_brl DESC
LIMIT 10;

-- Q6. Analyst Protection Proof (Constraint C2)
-- Verifies zero writes to fact_orders_historical between 08:00 and 22:00
SELECT
    operation_name,
    simulated_clock,
    rows_affected,
    within_protected_window
FROM historical_write_audit
ORDER BY audit_id;
