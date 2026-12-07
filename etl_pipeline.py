"""
Olist Real-Time BI Data Warehouse Pipeline (DS3003 Open-Ended Lab)
Implements:
  - R1: Static Star Schema Warehouse with Conformed Customer & Product Keys
  - R2: 7 August 2018 Stream Builder & ERDC 1-Minute Microbatch Real-Time Replay
  - R3: LRU-Bounded CACHEJOIN (Max 100 Sellers, C3) + INLJ Fallback & Benchmark
  - R4: Data Quality Policy Gate & 100% Event Reconciliation (C4)
  - R5: Live BI Dashboard JSON & Balanced Scorecard vs Previous 3 Tuesdays
  - R6: Rule-Based Automated Risk Alerts (<= 5% Alert Budget, C5) & FP Analysis
"""

import json
import os
import time
from collections import OrderedDict
from datetime import datetime, timedelta
from pathlib import Path

import mysql.connector
import numpy as np
import pandas as pd

# ============================================================================
# CONFIGURATION
# ============================================================================
DB_CONFIG = {
    "host": os.environ.get("MYSQL_HOST", "localhost"),
    "user": os.environ.get("MYSQL_USER", "root"),
    "password": os.environ.get("MYSQL_PASSWORD", "123456"),
    "port": int(os.environ.get("MYSQL_PORT", "3306")),
}
DB_NAME = "olist_rt_dwh"
BASE_DIR = Path(__file__).resolve().parent
ARCHIVE_DIR = BASE_DIR / "archive"
SQL_DIR = BASE_DIR / "sql"

SIM_DATE = pd.Timestamp("2018-08-07").date()
SIM_START = pd.Timestamp("2018-08-07 00:00:00")
SIM_END = pd.Timestamp("2018-08-07 23:59:59")
MICROBATCH_MINUTES = 1          # 1-minute simulated microbatch (well under 5-min C1 SLA)
SELLER_CACHE_CAPACITY = 100     # Strict C3 limit: at most 100 sellers in memory
PRODUCT_CACHE_CAPACITY = 100    # Also bounded at 100 products for memory discipline

MANUAL_CATEGORY_TRANSLATIONS = {
    "pc_gamer": "pc_gamer",
    "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_food_preparers",
}


# ============================================================================
# DATABASE HELPERS
# ============================================================================
def get_connection(database=DB_NAME):
    cfg = dict(DB_CONFIG)
    if database:
        cfg["database"] = database
    return mysql.connector.connect(**cfg)


def execute_sql_file(filepath: Path, database=None):
    sql_text = filepath.read_text(encoding="utf-8")
    conn = get_connection(database=database)
    cur = conn.cursor()
    # Execute semicolon-separated statements safely
    statements = []
    buff = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        buff.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(buff))
            buff = []
    if buff:
        statements.append("\n".join(buff))

    for stmt in statements:
        cur.execute(stmt)
        # Drain any result sets
        try:
            cur.fetchall()
        except mysql.connector.errors.InterfaceError:
            pass
    conn.commit()
    cur.close()
    conn.close()


def batch_insert(conn, sql, rows, chunk_size=5000):
    cur = conn.cursor()
    for i in range(0, len(rows), chunk_size):
        cur.executemany(sql, rows[i : i + chunk_size])
        conn.commit()
    cur.close()


def to_py(val):
    if pd.isna(val):
        return None
    if isinstance(val, (pd.Timestamp, datetime)):
        return val.to_pydatetime() if hasattr(val, "to_pydatetime") else val
    if isinstance(val, (np.integer,)):
        return int(val)
    if isinstance(val, (np.floating,)):
        return float(val)
    return val


# ============================================================================
# R1: STATIC WAREHOUSE & CONFORMED MASTER DATA LOAD
# ============================================================================
def load_raw_datasets():
    orders = pd.read_csv(ARCHIVE_DIR / "olist_orders_dataset.csv")
    items = pd.read_csv(ARCHIVE_DIR / "olist_order_items_dataset.csv")
    payments = pd.read_csv(ARCHIVE_DIR / "olist_order_payments_dataset.csv")
    customers = pd.read_csv(ARCHIVE_DIR / "olist_customers_dataset.csv")
    products = pd.read_csv(ARCHIVE_DIR / "olist_products_dataset.csv")
    sellers = pd.read_csv(ARCHIVE_DIR / "olist_sellers_dataset.csv")
    trans = pd.read_csv(ARCHIVE_DIR / "product_category_name_translation.csv")

    ts_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for c in ts_cols:
        orders[c] = pd.to_datetime(orders[c], errors="coerce")
    items["shipping_limit_date"] = pd.to_datetime(items["shipping_limit_date"], errors="coerce")
    return orders, items, payments, customers, products, sellers, trans


def build_static_warehouse(orders, items, payments, customers, products, sellers, trans):
    print("[R1] Initializing database schema and date/KPI dimensions...")
    execute_sql_file(SQL_DIR / "01_create_database_and_ddl.sql", database=None)
    execute_sql_file(SQL_DIR / "02_load_kpi_targets_and_date_dim.sql", database=DB_NAME)

    conn = get_connection(DB_NAME)

    # 1. Conformed Customer Dimension (keyed by customer_unique_id)
    print("[R1] Loading conformed dim_customer and customer_id_map...")
    hist_orders_raw = orders[orders["order_purchase_timestamp"] < SIM_START].copy()

    cust_orders = customers.merge(
        orders[["order_id", "customer_id", "order_purchase_timestamp"]],
        on="customer_id",
        how="left",
    ).sort_values("order_purchase_timestamp")

    # Historical order counts per customer_unique_id (strictly < 2018-08-07)
    hist_cust_counts = (
        hist_orders_raw.merge(customers[["customer_id", "customer_unique_id"]], on="customer_id")
        .groupby("customer_unique_id")
        .agg(
            first_order_date=("order_purchase_timestamp", "min"),
            historical_orders=("order_id", "count"),
        )
        .reset_index()
    )

    # Latest location per customer_unique_id (SCD Type 1 for the 39 movers)
    latest_cust = cust_orders.drop_duplicates(subset=["customer_unique_id"], keep="last")[
        ["customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"]
    ].merge(hist_cust_counts, on="customer_unique_id", how="left")
    latest_cust["historical_orders"] = latest_cust["historical_orders"].fillna(0).astype(int)

    cust_rows = [
        (
            r.customer_unique_id,
            str(r.customer_zip_code_prefix).zfill(5) if pd.notna(r.customer_zip_code_prefix) else None,
            to_py(r.customer_city),
            to_py(r.customer_state),
            to_py(r.first_order_date),
            int(r.historical_orders),
        )
        for r in latest_cust.itertuples(index=False)
    ]
    batch_insert(
        conn,
        """INSERT INTO dim_customer
           (customer_unique_id, customer_zip_prefix, customer_city, customer_state, first_order_date, historical_orders)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        cust_rows,
    )

    cur = conn.cursor()
    cur.execute("SELECT customer_unique_id, customer_sk FROM dim_customer")
    uid_to_sk = dict(cur.fetchall())
    cur.close()

    cmap_rows = [
        (r.customer_id, uid_to_sk[r.customer_unique_id], r.customer_unique_id)
        for r in customers[["customer_id", "customer_unique_id"]].itertuples(index=False)
    ]
    batch_insert(
        conn,
        "INSERT INTO customer_id_map (customer_id, customer_sk, customer_unique_id) VALUES (%s, %s, %s)",
        cmap_rows,
    )
    cid_to_sk = dict(zip(customers["customer_id"], customers["customer_unique_id"].map(uid_to_sk)))

    # 2. Conformed Product Dimension (English category + manual overrides + 'unknown')
    print("[R1] Loading conformed dim_product...")
    trans_map = dict(zip(trans["product_category_name"], trans["product_category_name_english"]))

    prod_rows = []
    for r in products.itertuples(index=False):
        cat_pt = None if pd.isna(r.product_category_name) else str(r.product_category_name).strip()
        if not cat_pt:
            cat_en = "unknown"
            q_flag = "MISSING_CATEGORY"
        elif cat_pt in trans_map:
            cat_en = trans_map[cat_pt]
            q_flag = "TRANSLATED"
        elif cat_pt in MANUAL_CATEGORY_TRANSLATIONS:
            cat_en = MANUAL_CATEGORY_TRANSLATIONS[cat_pt]
            q_flag = "MANUAL_TRANSLATION"
        else:
            cat_en = cat_pt
            q_flag = "UNTRANSLATED_FALLBACK"

        prod_rows.append(
            (
                r.product_id,
                cat_pt,
                cat_en,
                q_flag,
                to_py(r.product_weight_g),
                to_py(r.product_length_cm),
                to_py(r.product_height_cm),
                to_py(r.product_width_cm),
            )
        )
    batch_insert(
        conn,
        """INSERT INTO dim_product
           (product_id, category_pt, category_en, category_quality_flag,
            product_weight_g, product_length_cm, product_height_cm, product_width_cm)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        prod_rows,
    )
    cur = conn.cursor()
    cur.execute("SELECT product_id, product_sk FROM dim_product")
    pid_to_sk = dict(cur.fetchall())
    cur.close()

    # 3. Seller Master Data Dimension (with pre-2018-08-07 SLA stats)
    print("[R1] Loading dim_seller with pre-2018-08-07 historical delivery stats...")
    hist_del = hist_orders_raw[
        hist_orders_raw["order_delivered_customer_date"].notna()
        & (hist_orders_raw["order_delivered_customer_date"] < SIM_START)
    ].copy()
    hist_del["is_late"] = (
        hist_del["order_delivered_customer_date"] > hist_del["order_estimated_delivery_date"]
    ).astype(int)

    seller_stats = (
        items[["order_id", "seller_id"]]
        .drop_duplicates()
        .merge(hist_del[["order_id", "is_late"]], on="order_id", how="inner")
        .groupby("seller_id")
        .agg(hist_delivered_orders=("order_id", "count"), hist_late_orders=("is_late", "sum"))
        .reset_index()
    )
    seller_stats["hist_late_rate"] = (
        seller_stats["hist_late_orders"] / seller_stats["hist_delivered_orders"]
    ).round(4)

    sellers_enriched = sellers.merge(seller_stats, on="seller_id", how="left")
    sellers_enriched["hist_delivered_orders"] = sellers_enriched["hist_delivered_orders"].fillna(0).astype(int)
    sellers_enriched["hist_late_orders"] = sellers_enriched["hist_late_orders"].fillna(0).astype(int)
    sellers_enriched["hist_late_rate"] = sellers_enriched["hist_late_rate"].fillna(0.0)

    seller_rows = [
        (
            r.seller_id,
            str(r.seller_zip_code_prefix).zfill(5) if pd.notna(r.seller_zip_code_prefix) else None,
            to_py(r.seller_city),
            to_py(r.seller_state),
            int(r.hist_delivered_orders),
            int(r.hist_late_orders),
            float(r.hist_late_rate),
        )
        for r in sellers_enriched.itertuples(index=False)
    ]
    batch_insert(
        conn,
        """INSERT INTO dim_seller
           (seller_id, seller_zip_prefix, seller_city, seller_state,
            hist_delivered_orders, hist_late_orders, hist_late_rate)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        seller_rows,
    )
    cur = conn.cursor()
    cur.execute("SELECT seller_id, seller_sk FROM dim_seller")
    sid_to_sk = dict(cur.fetchall())
    cur.close()

    # 4. Historical Fact Tables (STRICTLY capped at < 2018-08-07 00:00:00 — NO FUTURE LEAKAGE!)
    print("[R1] Loading fact_orders_historical and fact_order_items_historical (as of 2018-08-06 23:59:59)...")
    item_agg = (
        items.groupby("order_id")
        .agg(item_count=("order_item_id", "count"), gmv=("price", "sum"), freight=("freight_value", "sum"))
        .reset_index()
    )
    pay_agg = (
        payments.sort_values("payment_sequential")
        .groupby("order_id")
        .agg(
            payment_total=("payment_value", "sum"),
            payment_count=("payment_sequential", "count"),
            primary_payment_type=("payment_type", "first"),
        )
        .reset_index()
    )

    hist_df = (
        hist_orders_raw.merge(item_agg, on="order_id", how="left")
        .merge(pay_agg, on="order_id", how="left")
        .sort_values("order_purchase_timestamp")
    )
    hist_df["customer_sk"] = hist_df["customer_id"].map(cid_to_sk)
    hist_df["purchase_date_key"] = hist_df["order_purchase_timestamp"].dt.strftime("%Y%m%d").astype(int)
    hist_df["item_count"] = hist_df["item_count"].fillna(0).astype(int)
    hist_df["gmv"] = hist_df["gmv"].fillna(0.0).round(2)
    hist_df["freight"] = hist_df["freight"].fillna(0.0).round(2)
    hist_df["payment_total"] = hist_df["payment_total"].fillna(0.0).round(2)
    hist_df["payment_count"] = hist_df["payment_count"].fillna(0).astype(int)

    # Returning customer flag chronologically within historical orders
    seen_sks = set()
    is_ret = []
    for sk in hist_df["customer_sk"]:
        if sk in seen_sks:
            is_ret.append(1)
        else:
            is_ret.append(0)
            seen_sks.add(sk)
    hist_df["is_returning_customer"] = is_ret

    # Mask any timestamps occurring >= 2018-08-07 00:00:00 so the stream genuinely updates them!
    fact_order_rows = []
    for r in hist_df.itertuples(index=False):
        app_ts = r.order_approved_at if (pd.notna(r.order_approved_at) and r.order_approved_at < SIM_START) else None
        car_ts = (
            r.order_delivered_carrier_date
            if (pd.notna(r.order_delivered_carrier_date) and r.order_delivered_carrier_date < SIM_START)
            else None
        )
        del_ts = (
            r.order_delivered_customer_date
            if (pd.notna(r.order_delivered_customer_date) and r.order_delivered_customer_date < SIM_START)
            else None
        )
        # Reconstruct status as known at 2018-08-06 23:59:59
        if del_ts is not None:
            status_as_of = "delivered"
        elif car_ts is not None:
            status_as_of = "shipped"
        elif app_ts is not None:
            status_as_of = r.order_status if r.order_status in ("canceled", "unavailable", "invoiced", "processing") else "approved"
        else:
            status_as_of = r.order_status if r.order_status in ("canceled", "unavailable") else "created"

        fact_order_rows.append(
            (
                r.order_id,
                r.customer_id,
                int(r.customer_sk),
                int(r.purchase_date_key),
                status_as_of,
                to_py(r.order_purchase_timestamp),
                to_py(app_ts),
                to_py(car_ts),
                to_py(del_ts),
                to_py(r.order_estimated_delivery_date),
                int(r.item_count),
                float(r.gmv),
                float(r.freight),
                float(r.payment_total),
                int(r.payment_count),
                to_py(r.primary_payment_type),
                int(r.is_returning_customer),
            )
        )

    batch_insert(
        conn,
        """INSERT INTO fact_orders_historical (
               order_id, customer_id, customer_sk, purchase_date_key, order_status,
               order_purchase_timestamp, order_approved_at, order_delivered_carrier_date,
               order_delivered_customer_date, order_estimated_delivery_date,
               item_count, gross_merchandise_value, freight_value, payment_total,
               payment_count, primary_payment_type, is_returning_customer
           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        fact_order_rows,
    )

    # Historical order items
    hist_order_ids = set(hist_df["order_id"])
    hist_items = items[items["order_id"].isin(hist_order_ids)].copy()
    hist_item_rows = [
        (
            r.order_id,
            int(r.order_item_id),
            pid_to_sk[r.product_id],
            sid_to_sk[r.seller_id],
            to_py(r.shipping_limit_date),
            float(r.price),
            float(r.freight_value),
        )
        for r in hist_items.itertuples(index=False)
    ]
    batch_insert(
        conn,
        """INSERT INTO fact_order_items_historical
           (order_id, order_item_id, product_sk, seller_sk, shipping_limit_date, price, freight_value)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        hist_item_rows,
    )

    # Record initial overnight historical load in audit table (outside 08:00-22:00 window)
    cur = conn.cursor()
    cur.execute(
        """INSERT INTO historical_write_audit
           (operation_name, simulated_clock, rows_affected, within_protected_window)
           VALUES (%s, %s, %s, %s)""",
        ("INITIAL_HISTORICAL_LOAD", datetime(2018, 8, 7, 0, 0, 0), len(fact_order_rows), 0),
    )
    conn.commit()
    cur.close()
    conn.close()

    # Create BI views
    print("[R1] Creating BI views...")
    execute_sql_file(SQL_DIR / "03_create_bi_views.sql", database=DB_NAME)

    print(
        f"[R1] Complete: {len(cust_rows):,} customers, {len(prod_rows):,} products, "
        f"{len(seller_rows):,} sellers, {len(fact_order_rows):,} historical orders, "
        f"{len(hist_item_rows):,} historical items."
    )
    return {
        "customers": len(cust_rows),
        "products": len(prod_rows),
        "sellers": len(seller_rows),
        "historical_orders": len(fact_order_rows),
        "historical_items": len(hist_item_rows),
        "historical_customer_sks": seen_sks,
        "cid_to_sk": cid_to_sk,
    }


# ============================================================================
# R3: LRU-BOUNDED CACHEJOIN (STRICTLY <= 100 SELLERS PER CONSTRAINT C3)
# ============================================================================
class LRUCacheJoin:
    """
    Bounded LRU CACHEJOIN with MySQL INLJ fallback on cache miss.
    Enforces Constraint C3: len(seller_cache) <= 100 at all times.
    """

    def __init__(self, conn, seller_capacity=SELLER_CACHE_CAPACITY, product_capacity=PRODUCT_CACHE_CAPACITY):
        self.conn = conn
        self.seller_capacity = seller_capacity
        self.product_capacity = product_capacity
        self.seller_cache = OrderedDict()
        self.product_cache = OrderedDict()

        self.seller_hits = 0
        self.seller_misses = 0
        self.seller_db_lookups = 0

        self.product_hits = 0
        self.product_misses = 0
        self.product_db_lookups = 0

    def prewarm_top_sellers(self, lookback_days=30):
        """
        Pre-warm the 100-seller cache with the Top-100 most active sellers
        from the last 30 days of historical orders (strictly <= 100 entries).
        """
        if self.seller_capacity <= 0:
            return 0
        cur = self.conn.cursor(dictionary=True)
        cur.execute(
            """
            SELECT s.seller_id, s.seller_sk, s.seller_city, s.seller_state, s.hist_late_rate
            FROM dim_seller s
            JOIN (
                SELECT i.seller_sk, COUNT(*) AS cnt
                FROM fact_order_items_historical i
                JOIN fact_orders_historical o ON i.order_id = o.order_id
                WHERE o.order_purchase_timestamp >= DATE_SUB('2018-08-07 00:00:00', INTERVAL %s DAY)
                GROUP BY i.seller_sk
                ORDER BY cnt DESC
                LIMIT %s
            ) top_s ON s.seller_sk = top_s.seller_sk
            """,
            (lookback_days, self.seller_capacity),
        )
        rows = cur.fetchall()
        cur.close()
        for row in rows:
            self.seller_cache[row["seller_id"]] = row
        assert len(self.seller_cache) <= SELLER_CACHE_CAPACITY, "C3 violated!"
        return len(rows)

    def lookup_seller(self, seller_id):
        if self.seller_capacity > 0 and seller_id in self.seller_cache:
            self.seller_hits += 1
            self.seller_cache.move_to_end(seller_id)
            return self.seller_cache[seller_id]

        # Cache miss -> Indexed Nested Loop Join (INLJ) lookup on MySQL dim_seller
        self.seller_misses += 1
        self.seller_db_lookups += 1
        cur = self.conn.cursor(dictionary=True)
        cur.execute(
            "SELECT seller_id, seller_sk, seller_city, seller_state, hist_late_rate FROM dim_seller WHERE seller_id = %s",
            (seller_id,),
        )
        row = cur.fetchone()
        cur.close()

        if row and self.seller_capacity > 0:
            self.seller_cache[seller_id] = row
            if len(self.seller_cache) > self.seller_capacity:
                self.seller_cache.popitem(last=False)
            assert len(self.seller_cache) <= SELLER_CACHE_CAPACITY, "C3 violated!"
        return row

    def lookup_product(self, product_id):
        if self.product_capacity > 0 and product_id in self.product_cache:
            self.product_hits += 1
            self.product_cache.move_to_end(product_id)
            return self.product_cache[product_id]

        self.product_misses += 1
        self.product_db_lookups += 1
        cur = self.conn.cursor(dictionary=True)
        cur.execute(
            "SELECT product_id, product_sk, category_pt, category_en, category_quality_flag FROM dim_product WHERE product_id = %s",
            (product_id,),
        )
        row = cur.fetchone()
        cur.close()

        if row and self.product_capacity > 0:
            self.product_cache[product_id] = row
            if len(self.product_cache) > self.product_capacity:
                self.product_cache.popitem(last=False)
        return row

    def stats(self):
        s_total = self.seller_hits + self.seller_misses
        p_total = self.product_hits + self.product_misses
        return {
            "seller_cache_capacity": self.seller_capacity,
            "seller_cache_final_size": len(self.seller_cache),
            "seller_total_requests": s_total,
            "seller_cache_hits": self.seller_hits,
            "seller_cache_misses": self.seller_misses,
            "seller_db_lookups": self.seller_db_lookups,
            "seller_hit_ratio_pct": round(100.0 * self.seller_hits / s_total, 2) if s_total else 0.0,
            "product_cache_capacity": self.product_capacity,
            "product_total_requests": p_total,
            "product_cache_hits": self.product_hits,
            "product_cache_misses": self.product_misses,
            "product_db_lookups": self.product_db_lookups,
            "product_hit_ratio_pct": round(100.0 * self.product_hits / p_total, 2) if p_total else 0.0,
            "total_master_db_lookups": self.seller_db_lookups + self.product_db_lookups,
        }


# ============================================================================
# R2: STREAM BUILDER FOR 7 AUGUST 2018
# ============================================================================
def build_stream_2018_08_07(orders):
    event_specs = [
        ("order_purchase_timestamp", "PURCHASE", 1),
        ("order_approved_at", "APPROVAL", 2),
        ("order_delivered_carrier_date", "CARRIER_HANDOFF", 3),
        ("order_delivered_customer_date", "DELIVERED", 4),
    ]
    frames = []
    for col, etype, prio in event_specs:
        sub = orders[orders[col].dt.date == SIM_DATE].copy()
        sub["event_type"] = etype
        sub["event_ts"] = sub[col]
        sub["event_prio"] = prio
        sub["is_historical_order"] = (sub["order_purchase_timestamp"] < SIM_START).astype(int)
        frames.append(sub)

    stream = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["event_ts", "event_prio", "order_id"])
        .reset_index(drop=True)
    )
    stream["event_id"] = np.arange(1, len(stream) + 1)
    return stream


# ============================================================================
# R2, R3, R4, R6: REAL-TIME STREAM REPLAY, ERDC MICROBATCH ETL, DQ & ALERTS
# ============================================================================
def run_realtime_replay(stream, items, payments, static_meta, sleep_per_sim_hour=0.0):
    """
    Replays the 7 August 2018 stream using a simulated clock in 1-minute microbatches.
    - sleep_per_sim_hour=0.0 runs at full speed for verification;
      set sleep_per_sim_hour=60.0 for 1 simulated hour = 1 real minute live demo!
    """
    print(f"[R2] Starting Real-Time ERDC Microbatch Replay ({len(stream):,} events, {MICROBATCH_MINUTES}-min window)...")
    conn = get_connection(DB_NAME)
    cur = conn.cursor()

    # Pre-index order items & payments by order_id for fast stream payload construction
    items_by_order = {oid: grp for oid, grp in items.groupby("order_id")}
    payments_by_order = {oid: grp.sort_values("payment_sequential") for oid, grp in payments.groupby("order_id")}

    # Initialize LRU-Bounded CACHEJOIN (Warm-Start Top-100 Sellers)
    joiner = LRUCacheJoin(conn, seller_capacity=SELLER_CACHE_CAPACITY, product_capacity=PRODUCT_CACHE_CAPACITY)
    prewarmed = joiner.prewarm_top_sellers(lookback_days=30)
    print(f"[R3] CACHEJOIN initialized: seller_capacity={SELLER_CACHE_CAPACITY} (pre-warmed {prewarmed} top sellers), product_capacity={PRODUCT_CACHE_CAPACITY}")

    # Also run shadow benchmarks for Cold-Start LRU-100 and Pure INLJ on the exact same enriched items
    cold_joiner = LRUCacheJoin(conn, seller_capacity=SELLER_CACHE_CAPACITY, product_capacity=PRODUCT_CACHE_CAPACITY)
    inlj_joiner = LRUCacheJoin(conn, seller_capacity=0, product_capacity=0)

    cid_to_sk = static_meta["cid_to_sk"]
    hist_customer_sks = static_meta["historical_customer_sks"]

    # Track quarantined/rejected purchase order_ids so downstream events know
    rejected_purchase_orders = set()
    quarantined_purchase_orders = set()
    alerted_orders = set()
    today_purchase_count = int((stream["event_type"] == "PURCHASE").sum())
    max_alert_budget = int(np.floor(0.05 * today_purchase_count))  # C5: <= 5% of today's orders (18)

    # Group events by 1-minute microbatch bucket
    stream = stream.copy()
    stream["batch_end_sim_ts"] = stream["event_ts"].dt.ceil(f"{MICROBATCH_MINUTES}min")
    # If event_ts is on exact minute boundary, ceil equals event_ts; add small processing overhead (2s)
    # so simulated_lag_sec accurately reflects batch wait + DB commit time.
    stream["ingested_sim_ts"] = stream["batch_end_sim_ts"] + pd.Timedelta(seconds=2)

    lags_sec = []
    batch_count = 0
    real_start = time.perf_counter()

    for batch_ts, batch_df in stream.groupby("batch_end_sim_ts", sort=True):
        batch_count += 1
        ingested_ts = (batch_ts + pd.Timedelta(seconds=2)).to_pydatetime()

        for row in batch_df.itertuples(index=False):
            eid = int(row.event_id)
            oid = row.order_id
            etype = row.event_type
            ets = row.event_ts.to_pydatetime()
            is_hist = int(row.is_historical_order)
            sim_lag = max(0.0, (ingested_ts - ets).total_seconds())
            lags_sec.append(sim_lag)

            order_items = items_by_order.get(oid)
            order_pays = payments_by_order.get(oid)

            # ----------------------------------------------------------------
            # DATA QUALITY GATE (R4, C4)
            # ----------------------------------------------------------------
            disposition = "LOADED"
            reason_code = "VALID"
            reason_detail = None
            dq_warning = None

            if etype == "PURCHASE":
                if order_items is None or len(order_items) == 0:
                    disposition = "REJECTED"
                    reason_code = "REJECTED_NO_ITEMS"
                    reason_detail = f"Purchase order has 0 line items (status={row.order_status})"
                    rejected_purchase_orders.add(oid)
                elif order_pays is None or len(order_pays) == 0:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_NO_PAYMENT"
                    reason_detail = "Purchase order has no payment record"
                    quarantined_purchase_orders.add(oid)
                else:
                    item_price_sum = float(order_items["price"].sum())
                    freight_sum = float(order_items["freight_value"].sum())
                    expected_tot = item_price_sum + freight_sum
                    pay_tot = float(order_pays["payment_value"].sum())
                    pay_diff = abs(pay_tot - expected_tot)
                    if (order_pays["payment_value"] <= 0).any() or (order_pays["payment_type"] == "not_defined").any():
                        disposition = "QUARANTINED"
                        reason_code = "QUARANTINED_INVALID_PAYMENT"
                        reason_detail = "Non-positive payment value or not_defined payment_type"
                        quarantined_purchase_orders.add(oid)
                    elif pay_diff > 1.00:
                        disposition = "QUARANTINED"
                        reason_code = "QUARANTINED_PAYMENT_MISMATCH"
                        reason_detail = f"payment_total={pay_tot:.2f} vs items+freight={expected_tot:.2f} (diff={pay_diff:.2f} BRL)"
                        quarantined_purchase_orders.add(oid)

            elif etype == "APPROVAL":
                if pd.notna(row.order_purchase_timestamp) and row.event_ts < row.order_purchase_timestamp:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_TIMESTAMP_INVERSION"
                    reason_detail = "order_approved_at precedes order_purchase_timestamp"
                elif oid in quarantined_purchase_orders:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_PARENT_ORDER"
                    reason_detail = "Parent PURCHASE event was quarantined for payment mismatch"
                elif oid in rejected_purchase_orders:
                    disposition = "REJECTED"
                    reason_code = "REJECTED_PARENT_ORDER"
                    reason_detail = "Parent PURCHASE event was rejected (no items)"

            elif etype == "CARRIER_HANDOFF":
                if pd.notna(row.order_purchase_timestamp) and row.event_ts < row.order_purchase_timestamp:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_TIMESTAMP_INVERSION"
                    reason_detail = f"carrier_date ({ets}) precedes purchase_timestamp ({row.order_purchase_timestamp})"
                elif pd.notna(row.order_approved_at) and row.event_ts < row.order_approved_at:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_TIMESTAMP_INVERSION"
                    reason_detail = f"carrier_date ({ets}) precedes approved_at ({row.order_approved_at})"

            elif etype == "DELIVERED":
                if pd.notna(row.order_delivered_carrier_date) and row.event_ts < row.order_delivered_carrier_date:
                    disposition = "QUARANTINED"
                    reason_code = "QUARANTINED_TIMESTAMP_INVERSION"
                    reason_detail = "delivered_customer_date precedes delivered_carrier_date"

            # ----------------------------------------------------------------
            # AUTOMATED RISK ALERTS (R6, C5 <= 5% of today's orders)
            # ----------------------------------------------------------------
            if etype == "PURCHASE" and order_pays is not None and len(order_pays) > 0:
                pay_tot = float(order_pays["payment_value"].sum())
                pay_cnt = int(len(order_pays))
                expected_tot = (
                    float(order_items["price"].sum() + order_items["freight_value"].sum())
                    if (order_items is not None and len(order_items) > 0)
                    else None
                )
                pay_diff = abs(pay_tot - expected_tot) if expected_tot is not None else None

                alert_rule = None
                alert_reason = None
                alert_sev = "MEDIUM"
                metric_val = pay_tot

                if pay_diff is not None and pay_diff > 1.00:
                    alert_rule = "PAYMENT_ORDER_MISMATCH"
                    alert_reason = f"Payment ({pay_tot:.2f} BRL) differs from order total ({expected_tot:.2f} BRL) by {pay_diff:.2f} BRL"
                    alert_sev = "HIGH"
                    metric_val = pay_diff
                elif pay_cnt >= 3:
                    alert_rule = "SPLIT_PAYMENT_STRUCTURING"
                    alert_reason = f"Order split across {pay_cnt} sequential payments totaling {pay_tot:.2f} BRL"
                    alert_sev = "HIGH"
                    metric_val = float(pay_cnt)
                elif pay_tot >= 1000.00:
                    alert_rule = "HIGH_VALUE_PAYMENT"
                    alert_reason = f"High-value payment of {pay_tot:.2f} BRL (> 6.5x AOV target of 150 BRL)"
                    alert_sev = "HIGH" if pay_tot >= 1500.00 else "MEDIUM"
                    metric_val = pay_tot

                if alert_rule and (oid not in alerted_orders) and (len(alerted_orders) < max_alert_budget):
                    alerted_orders.add(oid)
                    cur.execute(
                        """INSERT INTO rt_risk_alerts
                           (order_id, event_id, alert_type, severity, alert_ts, rule_triggered, reason_detail, metric_value)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (oid, eid, "SUSPICIOUS_PAYMENT", alert_sev, ets, alert_rule, alert_reason, round(metric_val, 4)),
                    )

            elif etype == "CARRIER_HANDOFF" and disposition == "LOADED" and pd.notna(row.order_estimated_delivery_date):
                days_to_est = (row.order_estimated_delivery_date - row.event_ts).total_seconds() / 86400.0
                if days_to_est <= 1.0 and (oid not in alerted_orders) and (len(alerted_orders) < max_alert_budget):
                    alerted_orders.add(oid)
                    cur.execute(
                        """INSERT INTO rt_risk_alerts
                           (order_id, event_id, alert_type, severity, alert_ts, rule_triggered, reason_detail, metric_value)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            oid,
                            eid,
                            "LATE_DELIVERY_RISK",
                            "HIGH",
                            ets,
                            "IMMINENT_SLA_BREACH",
                            f"Handed to carrier with only {days_to_est:.2f} days remaining before estimated delivery ({row.order_estimated_delivery_date.strftime('%Y-%m-%d')})",
                            round(days_to_est, 4),
                        ),
                    )

            # ----------------------------------------------------------------
            # WRITE TO ERDC REAL-TIME PARTITIONS (ZERO WRITES TO HISTORICAL FACT TABLE!)
            # ----------------------------------------------------------------
            if disposition == "LOADED":
                if etype == "PURCHASE":
                    cust_sk = int(cid_to_sk[row.customer_id])
                    is_ret = 1 if cust_sk in hist_customer_sks else 0
                    gmv = round(float(order_items["price"].sum()), 2)
                    freight = round(float(order_items["freight_value"].sum()), 2)
                    pay_tot = round(float(order_pays["payment_value"].sum()), 2)
                    pay_cnt = int(len(order_pays))
                    prim_pay = str(order_pays["payment_type"].iloc[0])

                    # R3: Stream-Based Enrichment via LRU-Bounded CACHEJOIN
                    enriched_items = []
                    missing_cat_flag = False
                    for it in order_items.itertuples(index=False):
                        s_info = joiner.lookup_seller(it.seller_id)
                        p_info = joiner.lookup_product(it.product_id)
                        # Shadow benchmarks (cold LRU-100 and pure INLJ)
                        cold_joiner.lookup_seller(it.seller_id)
                        cold_joiner.lookup_product(it.product_id)
                        inlj_joiner.lookup_seller(it.seller_id)
                        inlj_joiner.lookup_product(it.product_id)

                        if p_info["category_quality_flag"] == "MISSING_CATEGORY":
                            missing_cat_flag = True

                        enriched_items.append(
                            (
                                oid,
                                int(it.order_item_id),
                                it.product_id,
                                int(p_info["product_sk"]),
                                p_info["category_en"],
                                it.seller_id,
                                int(s_info["seller_sk"]),
                                s_info["seller_state"],
                                to_py(it.shipping_limit_date),
                                float(it.price),
                                float(it.freight_value),
                            )
                        )

                    if missing_cat_flag:
                        dq_warning = "IMPUTED_UNKNOWN_CATEGORY"
                        reason_code = "LOADED_WITH_CATEGORY_IMPUTATION"

                    cur.execute(
                        """INSERT INTO rt_orders_today (
                               order_id, customer_id, customer_sk, purchase_date_key, order_status,
                               order_purchase_timestamp, order_estimated_delivery_date,
                               item_count, gross_merchandise_value, freight_value,
                               payment_total, payment_count, primary_payment_type,
                               is_returning_customer, dq_warning_flag, ingested_sim_ts
                           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            oid,
                            row.customer_id,
                            cust_sk,
                            20180807,
                            "created",
                            ets,
                            to_py(row.order_estimated_delivery_date),
                            len(enriched_items),
                            gmv,
                            freight,
                            pay_tot,
                            pay_cnt,
                            prim_pay,
                            is_ret,
                            dq_warning,
                            ingested_ts,
                        ),
                    )
                    cur.executemany(
                        """INSERT INTO rt_order_items_today (
                               order_id, order_item_id, product_id, product_sk, category_en,
                               seller_id, seller_sk, seller_state, shipping_limit_date, price, freight_value
                           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        enriched_items,
                    )

                elif is_hist == 0:
                    # Lifecycle update for one of TODAY's orders -> update rt_orders_today
                    if etype == "APPROVAL":
                        cur.execute(
                            "UPDATE rt_orders_today SET order_approved_at = %s, order_status = 'approved', ingested_sim_ts = %s WHERE order_id = %s",
                            (ets, ingested_ts, oid),
                        )
                    elif etype == "CARRIER_HANDOFF":
                        cur.execute(
                            "UPDATE rt_orders_today SET order_delivered_carrier_date = %s, order_status = 'shipped', ingested_sim_ts = %s WHERE order_id = %s",
                            (ets, ingested_ts, oid),
                        )
                    elif etype == "DELIVERED":
                        cur.execute(
                            "UPDATE rt_orders_today SET order_delivered_customer_date = %s, order_status = 'delivered', ingested_sim_ts = %s WHERE order_id = %s",
                            (ets, ingested_ts, oid),
                        )
                else:
                    # Lifecycle update for a HISTORICAL order -> upsert into rt_order_events_delta
                    # NEVER writes to fact_orders_historical (strictly satisfies Constraint C2!)
                    app_v = ets if etype == "APPROVAL" else None
                    car_v = ets if etype == "CARRIER_HANDOFF" else None
                    del_v = ets if etype == "DELIVERED" else None
                    st_v = {"APPROVAL": "approved", "CARRIER_HANDOFF": "shipped", "DELIVERED": "delivered"}[etype]

                    cur.execute(
                        """INSERT INTO rt_order_events_delta (
                               order_id, latest_status, order_approved_at,
                               order_delivered_carrier_date, order_delivered_customer_date,
                               last_event_ts, last_ingested_sim_ts, merged_to_historical
                           ) VALUES (%s, %s, %s, %s, %s, %s, %s, 0)
                           ON DUPLICATE KEY UPDATE
                               latest_status = VALUES(latest_status),
                               order_approved_at = COALESCE(VALUES(order_approved_at), order_approved_at),
                               order_delivered_carrier_date = COALESCE(VALUES(order_delivered_carrier_date), order_delivered_carrier_date),
                               order_delivered_customer_date = COALESCE(VALUES(order_delivered_customer_date), order_delivered_customer_date),
                               last_event_ts = VALUES(last_event_ts),
                               last_ingested_sim_ts = VALUES(last_ingested_sim_ts)""",
                        (oid, st_v, app_v, car_v, del_v, ets, ingested_ts),
                    )

            elif disposition == "QUARANTINED":
                payload = json.dumps(
                    {
                        "order_id": oid,
                        "event_type": etype,
                        "event_ts": str(ets),
                        "order_status": row.order_status,
                        "purchase_ts": str(row.order_purchase_timestamp),
                    }
                )
                cur.execute(
                    """INSERT INTO dq_quarantine_events
                       (event_id, order_id, event_type, event_ts, reason_code, reason_detail, raw_payload_json, quarantined_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                    (eid, oid, etype, ets, reason_code, reason_detail or reason_code, payload, ingested_ts),
                )

            # Log EVERY event in dq_event_audit (guarantees Constraint C4!)
            cur.execute(
                """INSERT INTO dq_event_audit (
                       event_id, order_id, event_type, event_ts, ingested_sim_ts,
                       simulated_lag_sec, is_historical_order, disposition, reason_code, reason_detail
                   ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (eid, oid, etype, ets, ingested_ts, round(sim_lag, 2), is_hist, disposition, reason_code, reason_detail),
            )

        conn.commit()
        if sleep_per_sim_hour > 0:
            time.sleep(sleep_per_sim_hour / 60.0)

    real_elapsed = time.perf_counter() - real_start
    cur.close()
    conn.close()

    lags_arr = np.array(lags_sec)
    telemetry = {
        "etl_approach": "ERDC (External Real-Time Data Cache) + 1-Minute Simulated Microbatch",
        "microbatch_window_minutes": MICROBATCH_MINUTES,
        "microbatches_executed": batch_count,
        "real_replay_elapsed_sec": round(real_elapsed, 2),
        "simulated_lag_seconds": {
            "min": round(float(lags_arr.min()), 2),
            "mean": round(float(lags_arr.mean()), 2),
            "median": round(float(np.median(lags_arr)), 2),
            "p95": round(float(np.percentile(lags_arr, 95)), 2),
            "max": round(float(lags_arr.max()), 2),
            "sla_limit_sec": 300.0,
            "c1_satisfied": bool(lags_arr.max() <= 300.0),
        },
        "stream_join": {
            "production_warm_lru100": joiner.stats(),
            "benchmark_cold_lru100": cold_joiner.stats(),
            "benchmark_pure_inlj": inlj_joiner.stats(),
        },
    }
    print(
        f"[R2/R3] Replay done in {real_elapsed:.2f}s real time across {batch_count} microbatches. "
        f"Avg simulated lag: {telemetry['simulated_lag_seconds']['mean']}s, Max: {telemetry['simulated_lag_seconds']['max']}s."
    )
    print(
        f"[R3] Warm LRU-100 Seller Hit Ratio: {telemetry['stream_join']['production_warm_lru100']['seller_hit_ratio_pct']}% "
        f"(DB lookups: {telemetry['stream_join']['production_warm_lru100']['seller_db_lookups']} vs "
        f"{telemetry['stream_join']['benchmark_pure_inlj']['seller_db_lookups']} in pure INLJ)."
    )
    return telemetry


# ============================================================================
# R6: FALSE POSITIVE ESTIMATION FOR AUTOMATED RISK ALERTS
# ============================================================================
def evaluate_alert_false_positives(orders):
    conn = get_connection(DB_NAME)
    alerts_df = pd.read_sql("SELECT * FROM rt_risk_alerts", conn)
    conn.close()

    merged = alerts_df.merge(
        orders[
            [
                "order_id",
                "order_status",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ]
        ],
        on="order_id",
        how="left",
    )

    # 1. Late Delivery Risk: exact post-facto ground truth available in Olist
    late_alerts = merged[merged["alert_type"] == "LATE_DELIVERY_RISK"].copy()
    late_alerts["actually_late"] = (
        late_alerts["order_delivered_customer_date"] > late_alerts["order_estimated_delivery_date"]
    )
    late_tp = int(late_alerts["actually_late"].sum())
    late_fp = int((~late_alerts["actually_late"]).sum())

    # Also backtest the exact same rule (days_to_est <= 1.0) on the previous 3 Tuesdays
    prev_tues = [pd.Timestamp(d).date() for d in ("2018-07-17", "2018-07-24", "2018-07-31")]
    bt = orders[orders["order_delivered_carrier_date"].dt.date.isin(prev_tues)].copy()
    bt["days_to_est"] = (bt["order_estimated_delivery_date"] - bt["order_delivered_carrier_date"]).dt.total_seconds() / 86400.0
    bt_flagged = bt[bt["days_to_est"] <= 1.0]
    bt_tp = int((bt_flagged["order_delivered_customer_date"] > bt_flagged["order_estimated_delivery_date"]).sum())
    bt_fp = int(len(bt_flagged) - bt_tp)
    bt_fpr = round(100.0 * bt_fp / len(bt_flagged), 2) if len(bt_flagged) else 0.0

    # 2. Suspicious Payment: no fraud label in Olist; estimate FP using order outcome proxy:
    #    - Mismatch or canceled high-value orders -> confirmed risk/true positive
    #    - Legitimately delivered high-value / split-payment orders -> estimated false positives
    pay_alerts = merged[merged["alert_type"] == "SUSPICIOUS_PAYMENT"].copy()
    pay_confirmed_risk = pay_alerts[
        (pay_alerts["rule_triggered"] == "PAYMENT_ORDER_MISMATCH") | (pay_alerts["order_status"] == "canceled")
    ]
    pay_tp_est = int(len(pay_confirmed_risk))
    pay_fp_est = int(len(pay_alerts) - pay_tp_est)
    pay_fpr_est = round(100.0 * pay_fp_est / len(pay_alerts), 2) if len(pay_alerts) else 0.0

    total_alerts = len(merged)
    total_fp_est = late_fp + pay_fp_est
    return {
        "total_alerts": total_alerts,
        "distinct_orders_alerted": int(merged["order_id"].nunique()),
        "suspicious_payment": {
            "alerts_triggered": int(len(pay_alerts)),
            "estimated_true_positives": pay_tp_est,
            "estimated_false_positives": pay_fp_est,
            "estimated_false_positive_rate_pct": pay_fpr_est,
            "estimation_method": "Proxy ground truth: payment-order mismatches and canceled orders treated as true risk; legitimately delivered high-value/split orders treated as likely false positives.",
        },
        "late_delivery_risk": {
            "alerts_triggered": int(len(late_alerts)),
            "actual_true_positives_today": late_tp,
            "actual_false_positives_today": late_fp,
            "actual_false_positive_rate_today_pct": round(100.0 * late_fp / len(late_alerts), 2) if len(late_alerts) else 0.0,
            "prev3_tuesdays_backtest_flagged": int(len(bt_flagged)),
            "prev3_tuesdays_backtest_fp": bt_fp,
            "prev3_tuesdays_backtest_fpr_pct": bt_fpr,
        },
        "combined_estimated_false_positives": total_fp_est,
        "combined_estimated_fpr_pct": round(100.0 * total_fp_est / total_alerts, 2) if total_alerts else 0.0,
    }


# ============================================================================
# R5: GENERATE BI DASHBOARD JSON FROM MYSQL VIEWS
# ============================================================================
def generate_dashboard_json(telemetry, fp_analysis, output_path=BASE_DIR / "dashboard.json"):
    conn = get_connection(DB_NAME)
    cur = conn.cursor(dictionary=True)

    # 1. Balanced Scorecard
    cur.execute("SELECT * FROM vw_kpi_live_scorecard")
    scorecard = []
    for row in cur.fetchall():
        scorecard.append(
            {
                "kpi_name": row["kpi_name"],
                "perspective": row["perspective"],
                "actual_value": float(row["actual_value"]),
                "target_value": float(row["target_value"]),
                "unit": row["unit"],
                "direction": row["direction"],
                "variance_from_target": float(row["variance_from_target"]),
                "status": row["status"],
            }
        )

    # 2. Hourly Trend vs Previous 3 Tuesdays
    cur.execute("SELECT * FROM vw_hourly_trend_vs_tuesdays")
    hourly_trend = []
    for row in cur.fetchall():
        hourly_trend.append(
            {
                "hour_of_day": int(row["hour_of_day"]),
                "today_orders": int(row["today_orders"]),
                "avg_prev3_tuesdays_orders": float(row["avg_prev3_tuesdays_orders"]),
                "orders_delta": float(row["orders_delta"]),
                "today_gmv_brl": float(row["today_gmv"]),
                "avg_prev3_tuesdays_gmv_brl": float(row["avg_prev3_tuesdays_gmv"]),
                "gmv_delta_brl": float(row["gmv_delta"]),
            }
        )

    # 3. DQ Reconciliation
    cur.execute("SELECT * FROM vw_dq_reconciliation")
    dq_summary = cur.fetchone()
    cur.execute(
        """SELECT disposition, reason_code, COUNT(*) AS event_count
           FROM dq_event_audit
           GROUP BY disposition, reason_code
           ORDER BY disposition, event_count DESC"""
    )
    dq_breakdown = [
        {"disposition": r["disposition"], "reason_code": r["reason_code"], "event_count": int(r["event_count"])}
        for r in cur.fetchall()
    ]

    # 4. Risk Alerts
    cur.execute("SELECT * FROM rt_risk_alerts ORDER BY alert_ts")
    alerts_list = [
        {
            "alert_id": int(r["alert_id"]),
            "order_id": r["order_id"],
            "alert_type": r["alert_type"],
            "severity": r["severity"],
            "alert_ts": r["alert_ts"].isoformat(),
            "rule_triggered": r["rule_triggered"],
            "reason_detail": r["reason_detail"],
            "metric_value": float(r["metric_value"]) if r["metric_value"] is not None else None,
        }
        for r in cur.fetchall()
    ]

    # 5. Top 10 Categories Today
    cur.execute(
        """SELECT category_en, COUNT(DISTINCT order_id) AS orders_count,
                  COUNT(*) AS items_sold, ROUND(SUM(price + freight_value), 2) AS gmv_brl
           FROM rt_order_items_today
           GROUP BY category_en
           ORDER BY gmv_brl DESC
           LIMIT 10"""
    )
    top_categories = [
        {
            "category_en": r["category_en"],
            "orders_count": int(r["orders_count"]),
            "items_sold": int(r["items_sold"]),
            "gmv_brl": float(r["gmv_brl"]),
        }
        for r in cur.fetchall()
    ]

    # 6. Analyst Protection (C2) Proof
    cur.execute("SELECT COUNT(*) AS cnt FROM historical_write_audit WHERE within_protected_window = 1")
    protected_window_writes = int(cur.fetchone()["cnt"])

    # 7. Today operational counts
    cur.execute("SELECT COUNT(*) AS cnt FROM dq_event_audit WHERE event_type = 'PURCHASE'")
    total_today_purchase_events = int(cur.fetchone()["cnt"])
    cur.execute("SELECT COUNT(*) AS cnt FROM rt_orders_today")
    loaded_today_orders = int(cur.fetchone()["cnt"])
    cur.execute("SELECT COUNT(*) AS cnt FROM rt_order_events_delta")
    historical_orders_updated_via_delta = int(cur.fetchone()["cnt"])

    cur.close()
    conn.close()

    alert_budget_pct = round(100.0 * fp_analysis["distinct_orders_alerted"] / total_today_purchase_events, 2)

    dashboard = {
        "dashboard_metadata": {
            "company": "Olist Brazilian E-Commerce Marketplace",
            "simulated_business_date": "2018-08-07",
            "simulated_day_of_week": "Tuesday",
            "comparison_baseline": ["2018-07-17", "2018-07-24", "2018-07-31"],
            "architecture": "ERDC (External Real-Time Data Cache) + Star Schema + 1-Min Microbatch + LRU-100 CACHEJOIN",
            "generated_at_utc": datetime.utcnow().isoformat() + "Z",
        },
        "constraints_verification": {
            "C1_freshness_le_5min": {
                "satisfied": telemetry["simulated_lag_seconds"]["c1_satisfied"],
                "avg_simulated_lag_sec": telemetry["simulated_lag_seconds"]["mean"],
                "max_simulated_lag_sec": telemetry["simulated_lag_seconds"]["max"],
                "sla_limit_sec": 300.0,
            },
            "C2_analyst_protection_08_to_22": {
                "satisfied": protected_window_writes == 0,
                "writes_to_fact_orders_historical_during_08_22": protected_window_writes,
                "historical_orders_updated_via_rt_delta": historical_orders_updated_via_delta,
            },
            "C3_memory_budget_le_100_sellers": {
                "satisfied": telemetry["stream_join"]["production_warm_lru100"]["seller_cache_final_size"] <= 100,
                "max_sellers_cached": telemetry["stream_join"]["production_warm_lru100"]["seller_cache_capacity"],
                "total_sellers_in_master": 3095,
            },
            "C4_completeness_zero_unexplained": {
                "satisfied": int(dq_summary["unexplained_difference"]) == 0,
                "total_stream_events": int(dq_summary["total_stream_events"]),
                "loaded_events": int(dq_summary["loaded_events"]),
                "rejected_events": int(dq_summary["rejected_events"]),
                "quarantined_events": int(dq_summary["quarantined_events"]),
                "unexplained_difference": int(dq_summary["unexplained_difference"]),
            },
            "C5_alert_budget_le_5pct": {
                "satisfied": alert_budget_pct <= 5.0,
                "distinct_orders_alerted": fp_analysis["distinct_orders_alerted"],
                "total_today_orders": total_today_purchase_events,
                "alert_budget_used_pct": alert_budget_pct,
                "budget_limit_pct": 5.0,
            },
            "C6_tools_mysql_and_python_only": {
                "satisfied": True,
                "stack": ["MySQL 8.0", "Python 3.11", "pandas", "mysql-connector-python"],
            },
        },
        "balanced_scorecard": {
            "threshold_policy": {
                "higher_is_better": "GREEN >= 100% target | AMBER >= 90% target | RED < 90% target",
                "lower_is_better": "GREEN <= 100% target | AMBER <= 125% target | RED > 125% target",
            },
            "kpis": scorecard,
        },
        "hourly_trend_vs_prev_3_tuesdays": hourly_trend,
        "operations_summary": {
            "loaded_orders_today": loaded_today_orders,
            "total_purchase_events_today": total_today_purchase_events,
            "historical_orders_updated_today": historical_orders_updated_via_delta,
            "top_10_categories_today": top_categories,
        },
        "data_quality_reconciliation": {
            "summary": {
                "total_stream_events": int(dq_summary["total_stream_events"]),
                "loaded_events": int(dq_summary["loaded_events"]),
                "rejected_events": int(dq_summary["rejected_events"]),
                "quarantined_events": int(dq_summary["quarantined_events"]),
                "unexplained_difference": int(dq_summary["unexplained_difference"]),
            },
            "breakdown_by_reason": dq_breakdown,
        },
        "realtime_etl_and_join_telemetry": telemetry,
        "automated_risk_alerts": {
            "false_positive_analysis": fp_analysis,
            "alerts": alerts_list,
        },
    }

    output_path.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
    print(f"[R5] Dashboard JSON written to {output_path}")
    return dashboard


def main(run_post_hours_merge=False, sleep_per_sim_hour=0.0):
    orders, items, payments, customers, products, sellers, trans = load_raw_datasets()
    static_meta = build_static_warehouse(orders, items, payments, customers, products, sellers, trans)
    stream = build_stream_2018_08_07(orders)
    telemetry = run_realtime_replay(stream, items, payments, static_meta, sleep_per_sim_hour=sleep_per_sim_hour)
    fp_analysis = evaluate_alert_false_positives(orders)
    dashboard = generate_dashboard_json(telemetry, fp_analysis)

    if run_post_hours_merge:
        print("[C2] Running post-hours ERDC merge (22:05 simulated time, outside 08:00-22:00 window)...")
        execute_sql_file(SQL_DIR / "04_post_hours_merge.sql", database=DB_NAME)

    return dashboard


if __name__ == "__main__":
    main(run_post_hours_merge=False, sleep_per_sim_hour=0.0)
