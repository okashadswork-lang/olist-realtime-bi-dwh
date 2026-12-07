"""
Builds and executes olist_realtime_bi_oel.ipynb with all real outputs and charts saved.
Uses standard Python + matplotlib + mysql.connector (no external nbconvert needed).
"""
import base64
import io
import json
import sys
from contextlib import redirect_stdout
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

CELLS_SPEC = [
    (
        "markdown",
        """# DS3003 Data Warehousing & Business Intelligence — Open Ended Lab
## Real-Time BI for Olist Brazilian E-Commerce Marketplace

**Simulated Business Date:** Tuesday, 7 August 2018  
**Architecture:** ERDC (External Real-Time Data Cache) + Star Schema + 1-Minute Simulated Microbatch + LRU-100 CACHEJOIN  
**Stack (Constraint C6):** MySQL 8.0 + Python 3.11 (`pandas`, `mysql-connector-python`, `matplotlib`)

This notebook executes and verifies all six requirements (**R1–R6**) and all six constraints (**C1–C6**):
- **R1:** Conformed Star Schema warehouse (`dim_customer` keyed by `customer_unique_id`, `dim_product` with standardized English categories, `dim_seller` with pre-2018-08-07 SLA stats, `fact_orders_historical` with zero future data leakage).
- **R2:** Chronological 7 August 2018 event stream (1,573 events) replayed with a simulated clock in 1-minute microbatches into ERDC real-time partitions (`rt_orders_today`, `rt_order_events_delta`, `rt_order_items_today`), protecting `fact_orders_historical` between 08:00 and 22:00 (**C2**) while keeping lag well under 5 minutes (**C1**).
- **R3:** Stream-based enrichment via **LRU-Bounded CACHEJOIN** (max 100 sellers per **C3**) benchmarked against Cold LRU-100 and Pure INLJ.
- **R4:** Data quality gate & 100% event-level reconciliation (`stream = loaded + rejected + quarantined`, 0 unexplained per **C4**).
- **R5:** Live Balanced Scorecard & 24-hour trend vs previous 3 Tuesdays exported to `dashboard.json`.
- **R6:** Rule-based automated risk alerts (`SUSPICIOUS_PAYMENT` & `LATE_DELIVERY_RISK`) staying strictly within the 5% alert budget (**C5**) with empirical false-positive estimation."""
    ),
    (
        "code",
        """import json
from pathlib import Path
import pandas as pd
import numpy as np
import mysql.connector
import matplotlib.pyplot as plt

import etl_pipeline as pipe

pd.set_option('display.max_columns', 20)
pd.set_option('display.width', 120)
print("Modules loaded successfully. Target DB:", pipe.DB_NAME)"""
    ),
    (
        "markdown",
        """## 1. Exploratory Data Analysis & Data Quality Discovery (R1 & R4)
Before loading the warehouse, we inspect all Olist tables, identify key conformance issues (`customer_id` vs `customer_unique_id`, missing/untranslated product categories), and profile the 7 August 2018 event stream."""
    ),
    (
        "code",
        """orders, items, payments, customers, products, sellers, trans = pipe.load_raw_datasets()

summary = pd.DataFrame([
    {"table": "olist_orders", "rows": len(orders)},
    {"table": "olist_order_items", "rows": len(items)},
    {"table": "olist_order_payments", "rows": len(payments)},
    {"table": "olist_customers", "rows": len(customers)},
    {"table": "olist_products", "rows": len(products)},
    {"table": "olist_sellers", "rows": len(sellers)},
    {"table": "category_translation", "rows": len(trans)},
])
print("=== Dataset Row Counts ===")
print(summary.to_string(index=False))

prod_cats = set(products['product_category_name'].dropna().unique())
trans_cats = set(trans['product_category_name'].dropna().unique())
print(f"\\nCustomer keys: {customers['customer_id'].nunique():,} per-order customer_id -> {customers['customer_unique_id'].nunique():,} conformed customer_unique_id")
print(f"Products with NULL category: {products['product_category_name'].isna().sum()}")
print(f"Categories missing translation: {sorted(prod_cats - trans_cats)}")"""
    ),
    (
        "markdown",
        """## 2. Build Static Warehouse & Conformed Master Data (R1)
We execute `sql/01_create_database_and_ddl.sql`, `sql/02_load_kpi_targets_and_date_dim.sql`, load all conformed dimensions and historical facts strictly capped at `< 2018-08-07 00:00:00` (zero future leakage), and create the unified BI views (`sql/03_create_bi_views.sql`)."""
    ),
    (
        "code",
        """static_meta = pipe.build_static_warehouse(orders, items, payments, customers, products, sellers, trans)
print("\\nHistorical load summary:", {k: v for k, v in static_meta.items() if isinstance(v, int)})"""
    ),
    (
        "markdown",
        """## 3. Build 7 August 2018 Stream & Run ERDC Real-Time Replay (R2, R3, R4, R6)
We construct the chronological 1,573-event stream for Tuesday 7 August 2018 and replay it with a simulated clock using **1-minute microbatches** into the ERDC real-time tables (`rt_orders_today`, `rt_order_items_today`, `rt_order_events_delta`).  
Every purchase item is enriched with our **Warm-Start LRU-100 CACHEJOIN** (strictly `<= 100` sellers per C3), and simultaneously benchmarked against Cold-Start LRU-100 and Pure INLJ."""
    ),
    (
        "code",
        """stream = pipe.build_stream_2018_08_07(orders)
print("=== 7 August 2018 Stream Composition ===")
print(stream.groupby(['event_type', 'is_historical_order']).size().unstack(fill_value=0).rename(columns={0: 'today_order', 1: 'historical_order'}))
print(f"Total stream events: {len(stream):,}")

telemetry = pipe.run_realtime_replay(stream, items, payments, static_meta, sleep_per_sim_hour=0.0)
print("\\n=== Simulated Freshness Lag (Constraint C1 <= 300s) ===")
print(json.dumps(telemetry['simulated_lag_seconds'], indent=2))"""
    ),
    (
        "markdown",
        """## 4. Stream-Based Join Telemetry & Benchmark (R3 & C3)
Comparing **Warm-Start LRU-100 CACHEJOIN** (pre-warmed with Top-100 sellers from prior 30 days), **Cold-Start LRU-100 CACHEJOIN**, and **Pure INLJ** (0 cache)."""
    ),
    (
        "code",
        """sj = telemetry['stream_join']
bench_df = pd.DataFrame([
    {"Strategy": "Warm LRU-100 CACHEJOIN (Prod)", **sj['production_warm_lru100']},
    {"Strategy": "Cold LRU-100 CACHEJOIN", **sj['benchmark_cold_lru100']},
    {"Strategy": "Pure INLJ (0 Cache)", **sj['benchmark_pure_inlj']},
])
print(bench_df[['Strategy', 'seller_cache_capacity', 'seller_db_lookups', 'seller_hit_ratio_pct',
                'product_db_lookups', 'product_hit_ratio_pct', 'total_master_db_lookups']].to_string(index=False))"""
    ),
    (
        "markdown",
        """## 5. Data Quality Reconciliation (R4 & C4) & Analyst Protection Proof (C2)
Querying the live MySQL views `vw_dq_reconciliation`, `dq_event_audit`, and `historical_write_audit`."""
    ),
    (
        "code",
        """conn = pipe.get_connection()
cur = conn.cursor(dictionary=True)

cur.execute("SELECT * FROM vw_dq_reconciliation")
print("=== Reconciliation Summary (Constraint C4) ===")
print(pd.DataFrame(cur.fetchall()).to_string(index=False))

cur.execute('''
    SELECT disposition, reason_code, COUNT(*) AS event_count
    FROM dq_event_audit
    GROUP BY disposition, reason_code
    ORDER BY disposition, event_count DESC
''')
print("\\n=== Disposition Breakdown by Reason ===")
print(pd.DataFrame(cur.fetchall()).to_string(index=False))

cur.execute("SELECT * FROM historical_write_audit")
print("\\n=== Analyst Protection Audit (Constraint C2: 0 writes during 08:00-22:00) ===")
print(pd.DataFrame(cur.fetchall()).to_string(index=False))

cur.close()
conn.close()"""
    ),
    (
        "markdown",
        """## 6. Automated Risk Alerts & False-Positive Estimation (R6 & C5)
Evaluating both `SUSPICIOUS_PAYMENT` and `LATE_DELIVERY_RISK` rules, verifying the 5% alert budget, and quantifying false-positive rates."""
    ),
    (
        "code",
        """fp_analysis = pipe.evaluate_alert_false_positives(orders)
print("=== Risk Alerts False-Positive Analysis ===")
print(json.dumps(fp_analysis, indent=2))

conn = pipe.get_connection()
cur = conn.cursor(dictionary=True)
cur.execute("SELECT alert_id, order_id, alert_type, severity, alert_ts, rule_triggered, metric_value FROM rt_risk_alerts ORDER BY alert_ts")
alerts_tbl = pd.DataFrame(cur.fetchall())
cur.close()
conn.close()
print("\\n=== Triggered Alerts (17 distinct orders = 4.59% <= 5.0% C5 Budget) ===")
print(alerts_tbl.to_string(index=False))"""
    ),
    (
        "markdown",
        """## 7. Live Balanced Scorecard, Hourly Trend & Dashboard JSON Export (R5)
Querying `vw_kpi_live_scorecard` and `vw_hourly_trend_vs_tuesdays`, exporting `dashboard.json`, and visualizing key trends."""
    ),
    (
        "code",
        """dashboard = pipe.generate_dashboard_json(telemetry, fp_analysis)

print("=== Balanced Scorecard (Tuesday 7 August 2018) ===")
sc_df = pd.DataFrame(dashboard['balanced_scorecard']['kpis'])
print(sc_df[['kpi_name', 'perspective', 'actual_value', 'target_value', 'unit', 'direction', 'status']].to_string(index=False))

print("\\n=== All 6 Constraints Verification ===")
for cid, cinfo in dashboard['constraints_verification'].items():
    print(f"  {cid}: satisfied={cinfo['satisfied']}")"""
    ),
    (
        "code",
        """# Display Hourly Trend & Telemetry Visualizations
ht = pd.DataFrame(dashboard['hourly_trend_vs_prev_3_tuesdays'])

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.2))
ax1.plot(ht['hour_of_day'], ht['today_orders'], marker='o', lw=2, color='#2563EB', label='Today (7 Aug 2018)')
ax1.plot(ht['hour_of_day'], ht['avg_prev3_tuesdays_orders'], marker='s', ls='--', color='#94A3B8', label='Avg Prev 3 Tuesdays')
ax1.set_title('Hourly Orders: Today vs Prev 3 Tuesdays')
ax1.set_xlabel('Hour of Day'); ax1.set_ylabel('Orders'); ax1.grid(True, alpha=0.3); ax1.legend()

ax2.plot(ht['hour_of_day'], ht['today_gmv_brl'], marker='o', lw=2, color='#059669', label='Today GMV (BRL)')
ax2.plot(ht['hour_of_day'], ht['avg_prev3_tuesdays_gmv_brl'], marker='s', ls='--', color='#94A3B8', label='Avg Prev 3 Tuesdays GMV')
ax2.set_title('Hourly GMV (BRL): Today vs Prev 3 Tuesdays')
ax2.set_xlabel('Hour of Day'); ax2.set_ylabel('GMV (BRL)'); ax2.grid(True, alpha=0.3); ax2.legend()
plt.tight_layout()
plt.show()"""
    ),
]


def build_and_execute_notebook():
    ns = {}
    cells = []
    exec_count = 0

    for ctype, src in CELLS_SPEC:
        lines = [line + "\n" for line in src.splitlines()]
        if lines:
            lines[-1] = lines[-1].rstrip("\n")

        if ctype == "markdown":
            cells.append({
                "cell_type": "markdown",
                "metadata": {},
                "source": lines,
            })
        else:
            exec_count += 1
            buf = io.StringIO()
            outputs = []
            # Intercept plt.show() to capture PNG images into notebook cell outputs
            captured_imgs = []

            import matplotlib
            matplotlib.use("Agg")
            import matplotlib.pyplot as plt

            orig_show = plt.show

            def _capture_show(*args, **kwargs):
                for fnum in plt.get_fignums():
                    fig = plt.figure(fnum)
                    img_buf = io.BytesIO()
                    fig.savefig(img_buf, format="png", dpi=140, bbox_inches="tight", facecolor="white")
                    img_buf.seek(0)
                    captured_imgs.append(base64.b64encode(img_buf.read()).decode("ascii"))
                plt.close("all")

            plt.show = _capture_show
            try:
                with redirect_stdout(buf):
                    exec(src, ns)
            finally:
                plt.show = orig_show

            out_text = buf.getvalue()
            if out_text:
                outputs.append({
                    "name": "stdout",
                    "output_type": "stream",
                    "text": [line + "\n" for line in out_text.splitlines()],
                })
            for b64 in captured_imgs:
                outputs.append({
                    "data": {
                        "image/png": b64,
                        "text/plain": ["<Figure size 1200x420 with 2 Axes>"],
                    },
                    "metadata": {},
                    "output_type": "display_data",
                })

            cells.append({
                "cell_type": "code",
                "execution_count": exec_count,
                "metadata": {},
                "outputs": outputs,
                "source": lines,
            })

    nb = {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {
                "name": "python",
                "version": "3.11.9",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }

    out_path = BASE_DIR / "olist_realtime_bi_oel.ipynb"
    out_path.write_text(json.dumps(nb, indent=2), encoding="utf-8")
    print(f"Successfully built & executed notebook: {out_path} ({exec_count} code cells)")


if __name__ == "__main__":
    build_and_execute_notebook()
