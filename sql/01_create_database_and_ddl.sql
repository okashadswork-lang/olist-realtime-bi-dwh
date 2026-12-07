-- ============================================================================
-- 01_create_database_and_ddl.sql
-- Olist Real-Time BI Data Warehouse (ERDC + Star Schema Architecture)
-- Target DBMS: MySQL 8.0+
-- ============================================================================

DROP DATABASE IF EXISTS olist_rt_dwh;
CREATE DATABASE olist_rt_dwh
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE olist_rt_dwh;

-- ============================================================================
-- 1. CONFORMED DIMENSIONS & MASTER DATA (R1)
-- ============================================================================

CREATE TABLE dim_date (
    date_key        INT PRIMARY KEY,          -- YYYYMMDD
    full_date       DATE NOT NULL UNIQUE,
    day_of_week     TINYINT NOT NULL,         -- 1=Sun .. 7=Sat (MySQL DAYOFWEEK)
    day_name        VARCHAR(12) NOT NULL,
    is_tuesday      TINYINT(1) NOT NULL DEFAULT 0,
    day_of_month    TINYINT NOT NULL,
    month_num       TINYINT NOT NULL,
    month_name      VARCHAR(12) NOT NULL,
    quarter_num     TINYINT NOT NULL,
    year_num        SMALLINT NOT NULL
) ENGINE=InnoDB;

-- Conformed Customer Dimension: keyed by customer_unique_id (real person)
CREATE TABLE dim_customer (
    customer_sk          INT AUTO_INCREMENT PRIMARY KEY,
    customer_unique_id   VARCHAR(64) NOT NULL UNIQUE,
    customer_zip_prefix  VARCHAR(10),
    customer_city        VARCHAR(100),
    customer_state       CHAR(2),
    first_order_date     DATETIME,
    historical_orders    INT NOT NULL DEFAULT 0,
    INDEX idx_cust_state (customer_state)
) ENGINE=InnoDB;

-- Bridge mapping Olist's per-order customer_id -> conformed customer_sk
CREATE TABLE customer_id_map (
    customer_id          VARCHAR(64) PRIMARY KEY,
    customer_sk          INT NOT NULL,
    customer_unique_id   VARCHAR(64) NOT NULL,
    INDEX idx_cmap_sk (customer_sk),
    CONSTRAINT fk_cmap_customer FOREIGN KEY (customer_sk) REFERENCES dim_customer(customer_sk)
) ENGINE=InnoDB;

-- Conformed Product Dimension: standardized English category names
CREATE TABLE dim_product (
    product_sk            INT AUTO_INCREMENT PRIMARY KEY,
    product_id            VARCHAR(64) NOT NULL UNIQUE,
    category_pt           VARCHAR(100),
    category_en           VARCHAR(100) NOT NULL,
    category_quality_flag VARCHAR(32) NOT NULL DEFAULT 'TRANSLATED',
    product_weight_g      DECIMAL(10,2),
    product_length_cm     DECIMAL(10,2),
    product_height_cm     DECIMAL(10,2),
    product_width_cm      DECIMAL(10,2),
    INDEX idx_prod_cat_en (category_en)
) ENGINE=InnoDB;

-- Seller Master Data Dimension (with pre-2018-08-07 historical SLA stats)
CREATE TABLE dim_seller (
    seller_sk             INT AUTO_INCREMENT PRIMARY KEY,
    seller_id             VARCHAR(64) NOT NULL UNIQUE,
    seller_zip_prefix     VARCHAR(10),
    seller_city           VARCHAR(100),
    seller_state          CHAR(2),
    hist_delivered_orders INT NOT NULL DEFAULT 0,
    hist_late_orders      INT NOT NULL DEFAULT 0,
    hist_late_rate        DECIMAL(6,4) NOT NULL DEFAULT 0.0000,
    INDEX idx_seller_state (seller_state)
) ENGINE=InnoDB;

-- Balanced Scorecard KPI Targets (Section 4.2)
CREATE TABLE kpi_targets (
    kpi_id          INT AUTO_INCREMENT PRIMARY KEY,
    kpi_name        VARCHAR(120) NOT NULL UNIQUE,
    perspective     VARCHAR(60) NOT NULL,
    target_value    DECIMAL(12,4) NOT NULL,
    unit            VARCHAR(32) NOT NULL,
    direction       ENUM('higher_is_better', 'lower_is_better') NOT NULL
) ENGINE=InnoDB;

-- ============================================================================
-- 2. HISTORICAL FACT TABLES (READ-ONLY DURING 08:00-22:00 PER CONSTRAINT C2)
-- ============================================================================

CREATE TABLE fact_orders_historical (
    order_id                        VARCHAR(64) PRIMARY KEY,
    customer_id                     VARCHAR(64) NOT NULL,
    customer_sk                     INT NOT NULL,
    purchase_date_key               INT NOT NULL,
    order_status                    VARCHAR(32) NOT NULL,
    order_purchase_timestamp        DATETIME NOT NULL,
    order_approved_at               DATETIME NULL,
    order_delivered_carrier_date    DATETIME NULL,
    order_delivered_customer_date   DATETIME NULL,
    order_estimated_delivery_date   DATETIME NULL,
    item_count                      INT NOT NULL DEFAULT 0,
    gross_merchandise_value         DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    freight_value                   DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    payment_total                   DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    payment_count                   INT NOT NULL DEFAULT 0,
    primary_payment_type            VARCHAR(32),
    is_returning_customer           TINYINT(1) NOT NULL DEFAULT 0,
    INDEX idx_hist_purchase_date (purchase_date_key),
    INDEX idx_hist_purchase_ts (order_purchase_timestamp),
    INDEX idx_hist_cust_sk (customer_sk),
    CONSTRAINT fk_hist_cust FOREIGN KEY (customer_sk) REFERENCES dim_customer(customer_sk),
    CONSTRAINT fk_hist_date FOREIGN KEY (purchase_date_key) REFERENCES dim_date(date_key)
) ENGINE=InnoDB;

CREATE TABLE fact_order_items_historical (
    order_id              VARCHAR(64) NOT NULL,
    order_item_id         INT NOT NULL,
    product_sk            INT NOT NULL,
    seller_sk             INT NOT NULL,
    shipping_limit_date   DATETIME NULL,
    price                 DECIMAL(12,2) NOT NULL,
    freight_value         DECIMAL(12,2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id),
    INDEX idx_hist_items_prod (product_sk),
    INDEX idx_hist_items_seller (seller_sk),
    CONSTRAINT fk_hist_item_order FOREIGN KEY (order_id) REFERENCES fact_orders_historical(order_id),
    CONSTRAINT fk_hist_item_prod FOREIGN KEY (product_sk) REFERENCES dim_product(product_sk),
    CONSTRAINT fk_hist_item_seller FOREIGN KEY (seller_sk) REFERENCES dim_seller(seller_sk)
) ENGINE=InnoDB;

-- ============================================================================
-- 3. REAL-TIME ERDC PARTITION TABLES (R2, C1, C2)
--    All streaming writes on 2018-08-07 go ONLY to these tables during 08:00-22:00.
-- ============================================================================

-- Today's newly purchased orders (2018-08-07)
CREATE TABLE rt_orders_today (
    order_id                        VARCHAR(64) PRIMARY KEY,
    customer_id                     VARCHAR(64) NOT NULL,
    customer_sk                     INT NOT NULL,
    purchase_date_key               INT NOT NULL,
    order_status                    VARCHAR(32) NOT NULL,
    order_purchase_timestamp        DATETIME NOT NULL,
    order_approved_at               DATETIME NULL,
    order_delivered_carrier_date    DATETIME NULL,
    order_delivered_customer_date   DATETIME NULL,
    order_estimated_delivery_date   DATETIME NULL,
    item_count                      INT NOT NULL DEFAULT 0,
    gross_merchandise_value         DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    freight_value                   DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    payment_total                   DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    payment_count                   INT NOT NULL DEFAULT 0,
    primary_payment_type            VARCHAR(32),
    is_returning_customer           TINYINT(1) NOT NULL DEFAULT 0,
    dq_warning_flag                 VARCHAR(64) NULL,
    ingested_sim_ts                 DATETIME NOT NULL,
    INDEX idx_rt_pur_ts (order_purchase_timestamp),
    INDEX idx_rt_cust_sk (customer_sk)
) ENGINE=InnoDB;

-- Enriched line items for today's purchases (output of CACHEJOIN enrichment, R3)
CREATE TABLE rt_order_items_today (
    order_id              VARCHAR(64) NOT NULL,
    order_item_id         INT NOT NULL,
    product_id            VARCHAR(64) NOT NULL,
    product_sk            INT NOT NULL,
    category_en           VARCHAR(100) NOT NULL,
    seller_id             VARCHAR(64) NOT NULL,
    seller_sk             INT NOT NULL,
    seller_state          CHAR(2),
    shipping_limit_date   DATETIME NULL,
    price                 DECIMAL(12,2) NOT NULL,
    freight_value         DECIMAL(12,2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id),
    INDEX idx_rt_items_cat (category_en),
    INDEX idx_rt_items_seller (seller_sk)
) ENGINE=InnoDB;

-- Delta overlay table for lifecycle updates to HISTORICAL orders (C2 protection!)
-- Prevents any UPDATE to fact_orders_historical between 08:00 and 22:00.
CREATE TABLE rt_order_events_delta (
    order_id                        VARCHAR(64) PRIMARY KEY,
    latest_status                   VARCHAR(32) NULL,
    order_approved_at               DATETIME NULL,
    order_delivered_carrier_date    DATETIME NULL,
    order_delivered_customer_date   DATETIME NULL,
    last_event_ts                   DATETIME NOT NULL,
    last_ingested_sim_ts            DATETIME NOT NULL,
    merged_to_historical            TINYINT(1) NOT NULL DEFAULT 0,
    INDEX idx_delta_merged (merged_to_historical)
) ENGINE=InnoDB;

-- ============================================================================
-- 4. DATA QUALITY, RECONCILIATION & AUTOMATED RISK ALERTS (R4, R6, C4, C5)
-- ============================================================================

-- Complete event-level audit log guaranteeing C4: stream = loaded + rejected + quarantined
CREATE TABLE dq_event_audit (
    event_id            INT PRIMARY KEY,
    order_id            VARCHAR(64) NOT NULL,
    event_type          ENUM('PURCHASE', 'APPROVAL', 'CARRIER_HANDOFF', 'DELIVERED') NOT NULL,
    event_ts            DATETIME NOT NULL,
    ingested_sim_ts     DATETIME NOT NULL,
    simulated_lag_sec   DECIMAL(10,2) NOT NULL,
    is_historical_order TINYINT(1) NOT NULL,
    disposition         ENUM('LOADED', 'REJECTED', 'QUARANTINED') NOT NULL,
    reason_code         VARCHAR(64) NOT NULL,
    reason_detail       VARCHAR(255) NULL,
    INDEX idx_dq_disp (disposition),
    INDEX idx_dq_type (event_type)
) ENGINE=InnoDB;

-- Quarantined events held for Finance / Operations review
CREATE TABLE dq_quarantine_events (
    quarantine_id       INT AUTO_INCREMENT PRIMARY KEY,
    event_id            INT NOT NULL UNIQUE,
    order_id            VARCHAR(64) NOT NULL,
    event_type          VARCHAR(32) NOT NULL,
    event_ts            DATETIME NOT NULL,
    reason_code         VARCHAR(64) NOT NULL,
    reason_detail       VARCHAR(255) NOT NULL,
    raw_payload_json    TEXT NULL,
    quarantined_at      DATETIME NOT NULL
) ENGINE=InnoDB;

-- Rule-based automated risk alerts (R6, C5 <= 5% of today's orders)
CREATE TABLE rt_risk_alerts (
    alert_id            INT AUTO_INCREMENT PRIMARY KEY,
    order_id            VARCHAR(64) NOT NULL,
    event_id            INT NOT NULL,
    alert_type          ENUM('SUSPICIOUS_PAYMENT', 'LATE_DELIVERY_RISK') NOT NULL,
    severity            ENUM('HIGH', 'MEDIUM') NOT NULL,
    alert_ts            DATETIME NOT NULL,
    rule_triggered      VARCHAR(100) NOT NULL,
    reason_detail       VARCHAR(255) NOT NULL,
    metric_value        DECIMAL(12,4) NULL,
    INDEX idx_alert_type (alert_type),
    INDEX idx_alert_order (order_id)
) ENGINE=InnoDB;

-- Audit table proving zero writes to fact_orders_historical during 08:00-22:00 (C2)
CREATE TABLE historical_write_audit (
    audit_id            INT AUTO_INCREMENT PRIMARY KEY,
    operation_name      VARCHAR(100) NOT NULL,
    simulated_clock     DATETIME NOT NULL,
    rows_affected       INT NOT NULL,
    within_protected_window TINYINT(1) NOT NULL
) ENGINE=InnoDB;
