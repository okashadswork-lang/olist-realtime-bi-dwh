-- ============================================================================
-- 02_load_kpi_targets_and_date_dim.sql
-- Loads KPI targets (Section 4.2) and generates dim_date (2016-01-01 to 2018-12-31)
-- ============================================================================

USE olist_rt_dwh;

-- 1. Load Balanced Scorecard KPI Targets from Section 4.2 / kpi_targets.csv
TRUNCATE TABLE kpi_targets;

INSERT INTO kpi_targets (kpi_name, perspective, target_value, unit, direction) VALUES
('Daily gross merchandise value', 'Financial', 60000.0000, 'BRL', 'higher_is_better'),
('Average order value', 'Financial', 150.0000, 'BRL', 'higher_is_better'),
('Share of deliveries arriving after the estimated date', 'Customer', 5.0000, 'percent', 'lower_is_better'),
('Median time from purchase to approval', 'Internal process', 0.3000, 'hours', 'lower_is_better'),
('Share of orders from returning customers', 'Learning and growth', 5.0000, 'percent', 'higher_is_better');

-- 2. Populate dim_date using recursive CTE (MySQL 8.0+)
SET @@cte_max_recursion_depth = 2000;

INSERT IGNORE INTO dim_date (
    date_key, full_date, day_of_week, day_name, is_tuesday,
    day_of_month, month_num, month_name, quarter_num, year_num
)
WITH RECURSIVE dates AS (
    SELECT DATE('2016-01-01') AS dt
    UNION ALL
    SELECT DATE_ADD(dt, INTERVAL 1 DAY)
    FROM dates
    WHERE dt < '2018-12-31'
)
SELECT
    CAST(DATE_FORMAT(dt, '%Y%m%d') AS UNSIGNED) AS date_key,
    dt AS full_date,
    DAYOFWEEK(dt) AS day_of_week,
    DAYNAME(dt) AS day_name,
    CASE WHEN DAYOFWEEK(dt) = 3 THEN 1 ELSE 0 END AS is_tuesday,
    DAY(dt) AS day_of_month,
    MONTH(dt) AS month_num,
    MONTHNAME(dt) AS month_name,
    QUARTER(dt) AS quarter_num,
    YEAR(dt) AS year_num
FROM dates;
