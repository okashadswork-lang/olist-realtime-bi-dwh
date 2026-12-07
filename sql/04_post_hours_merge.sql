-- ============================================================================
-- 04_post_hours_merge.sql
-- Overnight ERDC Merge Job: Run ONLY after 22:00 simulated time (Constraint C2)
-- Flushes rt_order_events_delta updates into fact_orders_historical and logs audit.
-- ============================================================================

USE olist_rt_dwh;

-- Step 1: Apply real-time delta updates to historical orders (outside 08:00-22:00)
UPDATE fact_orders_historical h
JOIN rt_order_events_delta d
  ON h.order_id = d.order_id
SET
    h.order_status                  = COALESCE(d.latest_status, h.order_status),
    h.order_approved_at             = COALESCE(d.order_approved_at, h.order_approved_at),
    h.order_delivered_carrier_date  = COALESCE(d.order_delivered_carrier_date, h.order_delivered_carrier_date),
    h.order_delivered_customer_date = COALESCE(d.order_delivered_customer_date, h.order_delivered_customer_date)
WHERE d.merged_to_historical = 0;

SET @delta_merged := ROW_COUNT();

UPDATE rt_order_events_delta
SET merged_to_historical = 1
WHERE merged_to_historical = 0;

-- Step 2: Log the post-hours write in historical_write_audit (simulated_clock = 22:05:00)
INSERT INTO historical_write_audit (
    operation_name, simulated_clock, rows_affected, within_protected_window
) VALUES (
    'POST_HOURS_DELTA_MERGE', '2018-08-07 22:05:00', @delta_merged, 0
);
