"""
Generates the 5-page Design Report in both PDF (Design_Report.pdf) and DOCX (Design_Report.docx)
covering every requirement in Section 7 of DS3003 Open Ended Lab:
  - Architecture diagram
  - Every design decision (R1-R6) with alternatives rejected and why
  - Constraint tensions (C1-C6) and trade-off justification
  - Empirical measurements (lag, lookups, cache hit ratio, alert counts & FP estimates)
  - Data quality policy and full 1,573-event reconciliation
  - Limitations and future improvements
"""
import json
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import (
    Image,
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH

BASE_DIR = Path(__file__).resolve().parent
FIG_DIR = BASE_DIR / "figures"
dashboard = json.loads((BASE_DIR / "dashboard.json").read_text(encoding="utf-8"))


def build_pdf_report():
    pdf_path = BASE_DIR / "Design_Report.pdf"
    doc = SimpleDocTemplate(
        str(pdf_path),
        pagesize=A4,
        leftMargin=0.62 * inch,
        rightMargin=0.62 * inch,
        topMargin=0.58 * inch,
        bottomMargin=0.58 * inch,
        title="DS3003 Open Ended Lab - Real-Time BI Design Report",
    )

    styles = getSampleStyleSheet()
    title_st = ParagraphStyle("RTitle", parent=styles["Title"], fontSize=16.5, leading=20,
                              textColor=colors.HexColor("#0F172A"), spaceAfter=4)
    sub_st = ParagraphStyle("RSub", parent=styles["Normal"], fontSize=9.5, leading=13,
                            textColor=colors.HexColor("#475569"), alignment=TA_CENTER, spaceAfter=10)
    h1_st = ParagraphStyle("RH1", parent=styles["Heading1"], fontSize=12.0, leading=15,
                           textColor=colors.HexColor("#1D4ED8"), spaceBefore=9, spaceAfter=4)
    h2_st = ParagraphStyle("RH2", parent=styles["Heading2"], fontSize=10.0, leading=13,
                           textColor=colors.HexColor("#0F172A"), spaceBefore=6, spaceAfter=3)
    body_st = ParagraphStyle("RBody", parent=styles["Normal"], fontSize=8.9, leading=12.2,
                             textColor=colors.HexColor("#1E293B"), alignment=TA_JUSTIFY, spaceAfter=4)
    bullet_st = ParagraphStyle("RBullet", parent=body_st, leftIndent=14, firstLineIndent=-8, spaceAfter=2.5)
    cap_st = ParagraphStyle("RCap", parent=styles["Normal"], fontSize=8.0, leading=10.5,
                            textColor=colors.HexColor("#475569"), alignment=TA_CENTER, spaceBefore=2, spaceAfter=6)

    def make_table(data, col_widths):
        t = Table(data, colWidths=col_widths, repeatRows=1)
        t.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1E3A8A")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 7.8),
            ("LEADING", (0, 0), (-1, -1), 10.0),
            ("ALIGN", (0, 0), (-1, -1), "LEFT"),
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F8FAFC")]),
            ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E1")),
            ("TOPPADDING", (0, 0), (-1, -1), 3.5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 3.5),
            ("LEFTPADDING", (0, 0), (-1, -1), 4.5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 4.5),
        ]))
        return t

    story = []

    # ---- PAGE 1: TITLE, EXECUTIVE SUMMARY & ARCHITECTURE DIAGRAM ----
    story.append(Paragraph("Real-Time Business Intelligence for Olist Marketplace", title_st))
    story.append(Paragraph("DS3003 Data Warehousing & Business Intelligence Lab — Open Ended Lab Design Report<br/>Simulated Business Date: Tuesday, 7 August 2018 | Stack: MySQL 8.0 & Python 3.11", sub_st))

    story.append(Paragraph("1. Executive Summary & Architectural Overview", h1_st))
    story.append(Paragraph(
        "Olist requires a transition from nightly batch warehousing to a real-time Business Intelligence (BI) platform serving four stakeholder groups with competing demands: Operations (sub-5-minute freshness), Finance (a live Balanced Scorecard), Risk (automated alerts capped at 5% of daily orders), and Analysts (uninterrupted heavy historical queries between 08:00 and 22:00). Using the real Olist Brazilian E-Commerce dataset (99,441 orders; 94,729 historical orders prior to 7 August 2018 and 1,573 chronological stream events occurring on 7 August 2018), we designed and implemented an <b>External Real-Time Data Cache (ERDC) + Star Schema</b> warehouse in MySQL 8.0 driven by a <b>1-minute simulated microbatch</b> Python pipeline and an <b>LRU-bounded CACHEJOIN</b> (capped at 100 sellers).", body_st))
    story.append(Paragraph(
        "All six lab constraints (C1–C6) are verified empirically: simulated event-to-queryable lag averages <b>23.9s</b> (max <b>61.0s</b> vs. 300s SLA); <b>0 writes</b> touch <font face='Courier'>fact_orders_historical</font> during 08:00–22:00 despite 842 historical orders receiving live lifecycle updates; the warm LRU-100 seller cache achieves a <b>38.14%</b> hit ratio (cutting seller DB lookups from 430 to 266); event reconciliation accounts for all <b>1,573</b> stream events (1,565 loaded, 4 rejected, 4 quarantined, <b>0 unexplained</b>); and the rule-based risk engine flags <b>17 distinct orders (4.59%)</b>, staying safely inside the 5% review budget.", body_st))

    img_arch = Image(str(FIG_DIR / "architecture_diagram.png"), width=7.0 * inch, height=3.73 * inch)
    story.append(img_arch)
    story.append(Paragraph("Figure 1: End-to-End Real-Time BI Architecture combining ERDC Real-Time Partitions, Conformed Star Schema, 1-Minute Microbatch Ingestion, LRU-100 CACHEJOIN, Data Quality Gate, and Automated Risk Engine.", cap_st))

    story.append(Paragraph("2. Constraint Tensions & Strategic Trade-Offs (C1–C6)", h1_st))
    c_table = [
        ["Constraint", "Tension / Conflict", "Design Resolution & Verified Result"],
        ["C1 Freshness (<=5m)\nvs. C2 Analyst Prot.", "906 of 1,573 events (57.6%) update historical orders, yet fact_orders_historical cannot be written 08:00–22:00.", "ERDC delta overlay (rt_order_events_delta) + vw_orders_live COALESCE view. Avg lag 23.9s, max 61.0s; 0 historical writes 08:00–22:00."],
        ["C3 Memory (<=100)\nvs. R3 Join Speed", "3,095 sellers exist in master data, but in-memory cache is capped at 100 sellers (3.2% of table).", "Warm-Start LRU-100 CACHEJOIN seeded with prior 30-day Top-100 sellers + indexed MySQL INLJ fallback. Cuts seller DB lookups by 38.1%."],
        ["C4 Completeness\nvs. Dirty Real Data", "Real Olist data has missing items, payment mismatches, and inverted timestamps.", "Explicit DQ gate logs 100% of events in dq_event_audit (1,565 loaded + 4 rejected + 4 quarantined = 1,573; 0 unexplained)."],
        ["C5 Alert Budget\n(<=5%) vs. Recall", "63 of today's purchases eventually arrive late, but Risk can review at most 18 orders (5% of 370).", "High-precision rules (IMMINENT_SLA_BREACH <=1.0d + top payment anomalies) flag 17 orders (4.59%), prioritizing precision over raw recall."],
    ]
    story.append(make_table(c_table, [1.3 * inch, 2.55 * inch, 3.15 * inch]))

    # ---- PAGE 2: DESIGN DECISIONS R1, R2, R3 ----
    story.append(PageBreak())
    story.append(Paragraph("3. Core Design Decisions & Rejected Alternatives", h1_st))

    story.append(Paragraph("3.1 Static Warehouse & Conformed Keys (R1)", h2_st))
    story.append(Paragraph(
        "<b>Chosen Design:</b> A Star Schema in MySQL (<font face='Courier'>olist_rt_dwh</font>) with conformed surrogate-keyed dimensions (<font face='Courier'>dim_customer</font>, <font face='Courier'>dim_product</font>, <font face='Courier'>dim_seller</font>, <font face='Courier'>dim_date</font>, <font face='Courier'>kpi_targets</font>) and two historical fact tables (<font face='Courier'>fact_orders_historical</font>, <font face='Courier'>fact_order_items_historical</font>) strictly cut off at <font face='Courier'>2018-08-06 23:59:59</font>. Any lifecycle timestamp on a historical order occurring on or after 7 August 2018 is masked to NULL at initial load so the real-time stream genuinely updates those orders without future data leakage.", body_st))
    story.append(Paragraph(
        "• <b>Customer Conformance:</b> Because Olist generates a new <font face='Courier'>customer_id</font> per order (99,441 IDs), we conform <font face='Courier'>dim_customer</font> on <font face='Courier'>customer_unique_id</font> (96,096 real individuals) using SCD Type 1 (latest city/state for the 39 customers who relocated) plus a bridge table <font face='Courier'>customer_id_map</font>. <i>Rejected:</i> Using raw <font face='Courier'>customer_id</font> (would make returning-customer share 0%) or full SCD Type 2 (unnecessary join overhead for only 39 state movers).", bullet_st))
    story.append(Paragraph(
        "• <b>Product Category Conformance:</b> 71 Portuguese categories are mapped via <font face='Courier'>product_category_name_translation.csv</font>. Two untranslated categories (<font face='Courier'>pc_gamer</font>, 3 products; <font face='Courier'>portateis_cozinha_e_preparadores_de_alimentos</font>, 10 products) receive explicit manual English translations (<font face='Courier'>pc_gamer</font>, <font face='Courier'>portable_kitchen_food_preparers</font>). The 610 products with NULL categories are mapped to <font face='Courier'>unknown</font> with <font face='Courier'>category_quality_flag='MISSING_CATEGORY'</font>. <i>Rejected:</i> Dropping NULL-category products (would lose 4 valid revenue-bearing items today and distort GMV).", bullet_st))

    story.append(Paragraph("3.2 Real-Time Ingestion & Historical Updates (R2)", h2_st))
    story.append(Paragraph(
        "<b>Chosen Design:</b> <b>ERDC (External Real-Time Data Cache) + 1-Minute Simulated Microbatch</b>. The 1,573 events on 7 August 2018 (370 purchases, 444 approvals, 422 carrier handoffs, 337 deliveries) are replayed chronologically across 708 active 1-minute microbatches. Today's new orders land in <font face='Courier'>rt_orders_today</font> and <font face='Courier'>rt_order_items_today</font>. Lifecycle updates to historical orders (842 distinct historical orders) upsert into <font face='Courier'>rt_order_events_delta</font>, completely isolating <font face='Courier'>fact_orders_historical</font>. A unified BI view (<font face='Courier'>vw_orders_live</font>) overlays <font face='Courier'>rt_order_events_delta</font> via <font face='Courier'>LEFT JOIN + COALESCE</font> and unions <font face='Courier'>rt_orders_today</font>. After 22:00 (<font face='Courier'>sql/04_post_hours_merge.sql</font> at 22:05), a post-hours merge flushes deltas into <font face='Courier'>fact_orders_historical</font>.", body_st))
    story.append(Paragraph(
        "• <b>Rejected Alternatives:</b> (1) <i>Direct trickle-feed into fact_orders_historical</i> directly violates Constraint C2 and induces InnoDB row-lock contention against analyst scans; (2) <i>Pure Trickle & Flip</i> requires copying 94,729 historical orders + 107,447 items every few minutes, creating severe I/O thrashing in MySQL; (3) <i>5-minute microbatch</i> risks exceeding C1 when combined with commit latency—1-minute microbatches provide a 5x safety margin (max lag 61.0s).", bullet_st))

    story.append(Paragraph("3.3 Real-Time Transformation & Stream Join (R3)", h2_st))
    story.append(Paragraph(
        "<b>Chosen Design:</b> <b>Warm-Start LRU-Bounded CACHEJOIN (capacity = 100 sellers, 100 products)</b> with indexed MySQL INLJ fallback on cache misses. Because e-commerce seller activity is heavily skewed (Zipfian), pre-warming the 100-seller LRU cache from the Top-100 sellers of the prior 30 days maximizes hit ratio from the very first event while strictly enforcing <font face='Courier'>len(seller_cache) &lt;= 100</font> (Constraint C3). <i>Rejected:</i> (1) <i>Pure INLJ</i> issues 860 MySQL master lookups (430 seller + 430 product) with 0% reuse; (2) <i>MESHJOIN</i> is designed for continuous full-table disk scans of master data and is inefficient when only 252 of 3,095 sellers appear in a single day.", body_st))

    img_tel = Image(str(FIG_DIR / "cachejoin_and_lag_telemetry.png"), width=7.0 * inch, height=2.50 * inch)
    story.append(Spacer(1, 4))
    story.append(img_tel)
    story.append(Paragraph("Figure 2: (Left) Seller master-data MySQL lookups across join strategies under C3 (<=100 cached sellers); (Right) Simulated event-to-queryable freshness lag distribution vs. the 300s (5-minute) C1 SLA.", cap_st))

    sj = dashboard["realtime_etl_and_join_telemetry"]["stream_join"]
    j_table = [
        ["Stream Join Strategy", "Seller Cache Cap", "Seller DB Lookups", "Seller Hit Ratio", "Product DB Lookups", "Total Master Lookups"],
        ["Warm LRU-100 CACHEJOIN (Prod)", "100", str(sj["production_warm_lru100"]["seller_db_lookups"]), f"{sj['production_warm_lru100']['seller_hit_ratio_pct']}%", str(sj["production_warm_lru100"]["product_db_lookups"]), str(sj["production_warm_lru100"]["total_master_db_lookups"])],
        ["Cold LRU-100 CACHEJOIN", "100", str(sj["benchmark_cold_lru100"]["seller_db_lookups"]), f"{sj['benchmark_cold_lru100']['seller_hit_ratio_pct']}%", str(sj["benchmark_cold_lru100"]["product_db_lookups"]), str(sj["benchmark_cold_lru100"]["total_master_db_lookups"])],
        ["Pure INLJ (No Cache)", "0", str(sj["benchmark_pure_inlj"]["seller_db_lookups"]), "0.0%", str(sj["benchmark_pure_inlj"]["product_db_lookups"]), str(sj["benchmark_pure_inlj"]["total_master_db_lookups"])],
    ]
    story.append(make_table(j_table, [2.1 * inch, 0.95 * inch, 1.0 * inch, 0.95 * inch, 1.0 * inch, 1.0 * inch]))

    # ---- PAGE 3: DATA QUALITY POLICY & RECONCILIATION (R4) ----
    story.append(PageBreak())
    story.append(Paragraph("4. Data Quality Policy & Stream Reconciliation (R4 & C4)", h1_st))
    story.append(Paragraph(
        "Exploratory analysis of the full Olist dataset uncovered multiple real-world data integrity anomalies: 775 orders with zero line items, 1,359 orders with <font face='Courier'>carrier_date &lt; approved_at</font>, 166 with <font face='Courier'>carrier_date &lt; purchase_timestamp</font>, 23 with <font face='Courier'>delivered &lt; carrier</font>, 249 orders with payment-to-item discrepancies exceeding 1.00 BRL, 610 products with missing categories, and 2 untranslated categories. On 7 August 2018 specifically, four distinct anomaly classes occur in the 1,573-event stream. Every event passes through a deterministic Data Quality Gate and is logged in <font face='Courier'>dq_event_audit</font> with an explicit disposition (<font face='Courier'>LOADED</font>, <font face='Courier'>REJECTED</font>, or <font face='Courier'>QUARANTINED</font>).", body_st))

    dq_policy = [
        ["Issue Discovered", "Scope (7 Aug)", "Action / Policy", "Justification"],
        ["Purchase with 0 line items\n(canceled voucher orders)", "4 PURCHASE\nevents", "REJECT\n(REJECTED_NO_ITEMS)", "Cannot enrich with product/seller master data or attribute GMV; excluded from rt_orders_today."],
        ["Carrier handoff precedes\npurchase & approval time", "2 CARRIER_\nHANDOFF", "QUARANTINE\n(TIMESTAMP_INVERSION)", "Physically impossible chronology; routed to dq_quarantine_events for Operations audit."],
        ["Payment differs from\nprice+freight by >1.00 BRL", "1 PURCHASE +\n1 APPROVAL", "QUARANTINE\n(PAYMENT_MISMATCH)", "Order 40c3b6... paid 63.10 vs 58.33 BRL (+4.77 BRL diff); held for Finance reconciliation."],
        ["Product category is NULL\n(missing taxonomy)", "2 PURCHASE\n(4 items)", "IMPUTE & LOAD\n(category='unknown')", "Valid revenue-bearing orders; imputed to 'unknown' and flagged via dq_warning_flag."],
        ["Other defensive rules\n(val<=0, not_defined, etc.)", "0 events\non 7 Aug", "QUARANTINE if\nencountered", "Protects production pipeline against historical anomaly types if they recur."],
    ]
    story.append(make_table(dq_policy, [1.65 * inch, 0.9 * inch, 1.45 * inch, 3.0 * inch]))
    story.append(Spacer(1, 6))

    story.append(Paragraph("4.1 Full Stream Reconciliation Table (Constraint C4 Verification)", h2_st))
    rec_rows = [["Disposition", "Reason Code", "Event Count", "Share of Stream"]]
    for item in dashboard["data_quality_reconciliation"]["breakdown_by_reason"]:
        pct = 100.0 * item["event_count"] / 1573.0
        rec_rows.append([item["disposition"], item["reason_code"], str(item["event_count"]), f"{pct:.2f}%"])
    rec_rows.append(["TOTAL RECONCILED", "1,565 Loaded + 4 Rejected + 4 Quarantined (Unexplained = 0)", "1,573", "100.00%"])
    story.append(make_table(rec_rows, [1.4 * inch, 3.6 * inch, 1.0 * inch, 1.0 * inch]))

    story.append(Spacer(1, 8))
    story.append(Paragraph("5. Live BI Dashboard & Balanced Scorecard (R5)", h1_st))
    story.append(Paragraph(
        "The MySQL view <font face='Courier'>vw_kpi_live_scorecard</font> computes all five KPIs from Section 4.2 live against <font face='Courier'>kpi_targets</font>. Scorecard statuses respect each KPI's direction: for <i>higher_is_better</i>, GREEN >= 100% of target, AMBER >= 90%, RED &lt; 90%; for <i>lower_is_better</i>, GREEN &lt;= 100% of target, AMBER &lt;= 125%, RED &gt; 125%. GMV is defined consistently as total order merchandise value (item price + freight) across loaded orders today.", body_st))

    sc_rows = [["KPI Name", "Perspective", "Actual", "Target", "Direction", "Status"]]
    for k in dashboard["balanced_scorecard"]["kpis"]:
        sc_rows.append([
            k["kpi_name"], k["perspective"],
            f"{k['actual_value']:,.2f} {k['unit']}" if k["unit"] != "hours" else f"{k['actual_value']:.4f} h",
            f"{k['target_value']:,.2f} {k['unit']}" if k["unit"] != "hours" else f"{k['target_value']:.2f} h",
            k["direction"].replace("_", " "),
            k["status"],
        ])
    story.append(make_table(sc_rows, [2.25 * inch, 1.05 * inch, 1.05 * inch, 0.95 * inch, 1.05 * inch, 0.65 * inch]))
    story.append(Spacer(1, 6))

    img_ht = Image(str(FIG_DIR / "hourly_trend_comparison.png"), width=7.0 * inch, height=2.55 * inch)
    story.append(img_ht)
    story.append(Paragraph("Figure 3: 24-Hour Order Volume and GMV (BRL) on Tuesday 7 August 2018 vs. the Average of the Previous Three Tuesdays (17 Jul, 24 Jul, 31 Jul 2018). Today outperforms the 3-Tuesday baseline in both orders (365 loaded vs. 271.3 avg) and GMV (58,236 vs. 45,748 BRL avg).", cap_st))

    # ---- PAGE 4: AUTOMATED DECISIONS (R6), LIMITATIONS & CONCLUSION ----
    story.append(PageBreak())
    story.append(Paragraph("6. Automated Rule-Based Risk Decisions & False-Positive Analysis (R6 & C5)", h1_st))
    story.append(Paragraph(
        "Constraint C5 caps the Risk team's daily review capacity at <b>5% of today's orders</b> (at most 18 distinct orders out of 370 purchases). To avoid alert fatigue while catching actionable financial and fulfillment risks in real time, we implemented a two-domain rule engine writing to <font face='Courier'>rt_risk_alerts</font>:", body_st))
    story.append(Paragraph(
        "• <b>Case 1 — Suspicious Payments (<font face='Courier'>SUSPICIOUS_PAYMENT</font>, 6 alerts):</b> Triggered on PURCHASE events if (a) <font face='Courier'>|payment_total - (price+freight)| &gt; 1.00 BRL</font> (1 alert: order <font face='Courier'>40c3b6...</font>, +4.77 BRL mismatch), (b) <font face='Courier'>payment_count &gt;= 3</font> split-payment structuring (1 alert: order <font face='Courier'>0b47f5...</font>, 7 sequential payments), or (c) <font face='Courier'>payment_total &gt;= 1,000 BRL</font> (>6.5x AOV target; 4 alerts including a 3,184.34 BRL canceled voucher order).", bullet_st))
    story.append(Paragraph(
        "• <b>Case 2 — Late Delivery Risk (<font face='Courier'>LATE_DELIVERY_RISK</font>, 11 alerts):</b> Triggered on CARRIER_HANDOFF events when an order is handed to the carrier with <font face='Courier'>days_to_estimated_delivery &lt;= 1.0 day</font> (<=24 hours left before the promised date, including 3 orders already past their estimated date at handoff). Operating at carrier handoff gives Operations immediate intervention leverage (carrier escalation or proactive customer notification) with exceptionally high precision.", bullet_st))

    fp = dashboard["automated_risk_alerts"]["false_positive_analysis"]
    fp_table = [
        ["Alert Category", "Alerts Triggered", "Est./Actual TP", "Est./Actual FP", "Est. FPR", "Evaluation Basis"],
        ["SUSPICIOUS_PAYMENT", str(fp["suspicious_payment"]["alerts_triggered"]), str(fp["suspicious_payment"]["estimated_true_positives"]), str(fp["suspicious_payment"]["estimated_false_positives"]), f"{fp['suspicious_payment']['estimated_false_positive_rate_pct']}%", "Proxy: mismatch + canceled = TP; delivered high-value/split = FP"],
        ["LATE_DELIVERY_RISK", str(fp["late_delivery_risk"]["alerts_triggered"]), str(fp["late_delivery_risk"]["actual_true_positives_today"]), str(fp["late_delivery_risk"]["actual_false_positives_today"]), f"{fp['late_delivery_risk']['actual_false_positive_rate_today_pct']}% (9.1% BT)", "Exact ground truth today (11/11 late); 3-Tuesday backtest: 1/11 FP"],
        ["TOTAL (C5: 4.59% <= 5%)", str(fp["total_alerts"]), str(fp["total_alerts"] - fp["combined_estimated_false_positives"]), str(fp["combined_estimated_false_positives"]), f"{fp['combined_estimated_fpr_pct']}%", "17 distinct orders out of 370 today orders (within 18-order budget)"],
    ]
    story.append(Spacer(1, 3))
    story.append(make_table(fp_table, [1.45 * inch, 0.78 * inch, 0.82 * inch, 0.82 * inch, 0.88 * inch, 2.25 * inch]))

    story.append(Paragraph(
        "<b>Why High Precision Was Favored Over Recall:</b> On 7 August 2018, 41 carrier-handoff orders eventually arrived late. Lowering the threshold to <font face='Courier'>days_to_est &lt;= 2.0</font> would capture 18 late orders (higher recall) but generate 24 alerts on late-risk alone—breaching C5's 18-order budget before counting any payment alerts. Setting <font face='Courier'>days_to_est &lt;= 1.0</font> achieves <b>100% precision today (90.9% on 3-Tuesday backtest)</b> and leaves 6 slots for suspicious payment review.", body_st))

    story.append(Paragraph("7. Operational Insights from the 7 August 2018 Live Run", h1_st))
    story.append(Paragraph(
        "• <b>Strong Revenue Momentum, Tight GMV Margin:</b> Today's GMV reached <b>58,236.05 BRL</b> (97.1% of the 60,000 BRL target — AMBER), up +27.3% over the previous 3-Tuesday average (45,748 BRL). AOV is healthy at <b>159.55 BRL</b> (GREEN vs. 150 BRL target), led by <font face='Courier'>health_beauty</font> (9,295 BRL) and <font face='Courier'>housewares</font> (5,413 BRL).", bullet_st))
    story.append(Paragraph(
        "• <b>Retention Is the Critical Red Flag:</b> Only <b>2.19%</b> of today's loaded orders came from returning customers (RED vs. 5% target). Conforming <font face='Courier'>dim_customer</font> on <font face='Courier'>customer_unique_id</font> exposes a structural retention gap that Finance and Marketing should prioritize via post-purchase loyalty campaigns.", bullet_st))
    story.append(Paragraph(
        "• <b>Fast Approvals, Elevated Late Deliveries:</b> Median approval time is <b>0.2825 hours</b> (~17 minutes, GREEN vs. 0.30h target), while <b>6.23%</b> of today's 337 deliveries arrived late (AMBER vs. 5% target), validating the need for our real-time carrier-handoff SLA alerts.", bullet_st))

    story.append(Paragraph("8. Limitations & Future Improvements", h1_st))
    story.append(Paragraph(
        "1. <b>Single-Node MySQL & Simulated Clock:</b> Constraint C6 limits the stack to MySQL and Python without distributed brokers (Kafka) or stream engines (Flink). At 100x higher velocity, single-node MySQL microbatch commits and INLJ cache-miss lookups would become bottlenecks; migrating to partitioned Kafka + Redis/Flink would scale horizontally.", bullet_st))
    story.append(Paragraph(
        "2. <b>Product Cache Hit Ratio (16.05%):</b> Because 32,951 distinct products have a much flatter long-tail distribution than 3,095 sellers, a 100-product LRU cache yields 16.05% hits vs. 38.14% for sellers. Adding category-level pre-aggregation or a slightly larger product cache (outside C3's seller cap) would further cut master lookups.", bullet_st))
    story.append(Paragraph(
        "3. <b>Absence of True Fraud Labels:</b> Olist does not publish chargeback/fraud labels, so <font face='Courier'>SUSPICIOUS_PAYMENT</font> false-positive rates rely on canceled/mismatch proxies. Integrating Risk team review feedback into a labeled feedback loop would enable supervised ML fraud scoring.", bullet_st))
    story.append(Paragraph(
        "4. <b>View Overlay Overhead at High Delta Volume:</b> While <font face='Courier'>vw_orders_live</font> overlays only 842 delta rows cleanly today, high-velocity marketplaces should index <font face='Courier'>rt_order_events_delta(order_id, merged_to_historical)</font> and schedule nightly post-hours merges (<font face='Courier'>04_post_hours_merge.sql</font>) to keep the delta table compact.", bullet_st))
    story.append(Paragraph(
        "5. <b>Late-Delivery Recall Trade-Off:</b> Catching late deliveries only at carrier handoff misses sellers who fail to hand off packages on time. Adding a scheduled 'missed shipping_limit_date' sweep would catch pre-handoff delays if the Risk team expands its 5% review budget.", bullet_st))

    doc.build(story)
    print(f"PDF Design Report written to {pdf_path}")


def build_docx_report():
    docx_path = BASE_DIR / "Design_Report.docx"
    d = Document()
    for section in d.sections:
        section.top_margin = Inches(0.65)
        section.bottom_margin = Inches(0.65)
        section.left_margin = Inches(0.7)
        section.right_margin = Inches(0.7)

    h = d.add_heading("Real-Time Business Intelligence for Olist Marketplace", level=0)
    h.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p = d.add_paragraph("DS3003 Data Warehousing & Business Intelligence Lab — Open Ended Lab Design Report\nSimulated Date: Tuesday, 7 August 2018 | Stack: MySQL 8.0 & Python 3.11")
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER

    d.add_heading("1. Executive Summary & Architecture", level=1)
    d.add_paragraph(
        "To serve Operations (<=5 min freshness), Finance (Balanced Scorecard), Risk (<=5% automated alerts), and Analysts "
        "(zero historical writes 08:00–22:00), we built an External Real-Time Data Cache (ERDC) + Star Schema warehouse in MySQL 8.0 "
        "fed by a 1-minute simulated microbatch Python pipeline and a Warm-Start LRU-100 CACHEJOIN. All six constraints (C1–C6) "
        "are satisfied: avg simulated lag 23.9s (max 61.0s), 0 writes to fact_orders_historical during 08:00–22:00, 38.14% seller cache "
        "hit ratio (<=100 sellers cached), 1,573/1,573 events reconciled (0 unexplained), and 17 distinct orders alerted (4.59% <= 5%)."
    )
    d.add_picture(str(FIG_DIR / "architecture_diagram.png"), width=Inches(6.8))

    d.add_heading("2. Design Decisions & Rejected Alternatives (R1–R6)", level=1)
    decisions = [
        ("R1 Static Warehouse & Conformed Keys",
         "Conformed dim_customer on customer_unique_id (96,096 real customers vs 99,441 per-order IDs) with customer_id_map bridge; "
         "conformed dim_product to English categories with manual translations for pc_gamer and portateis_cozinha_e_preparadores_de_alimentos "
         "and 'unknown' for 610 NULL categories; historical facts strictly cut off at < 2018-08-07 00:00:00 (zero future leakage). "
         "Rejected: raw customer_id (breaks returning customer KPI) and dropping NULL-category products (loses valid GMV)."),
        ("R2 Real-Time Ingestion (ERDC + 1-Min Microbatch)",
         "Replayed 1,573 events across 708 1-minute simulated microbatches. Today's purchases write to rt_orders_today; 842 historical order "
         "updates upsert into rt_order_events_delta without touching fact_orders_historical (C2). vw_orders_live overlays deltas via COALESCE. "
         "Post-hours merge (04_post_hours_merge.sql) runs at 22:05. Rejected: direct trickle-feed (violates C2) and pure trickle & flip (excessive I/O)."),
        ("R3 Stream-Based Join (Warm LRU-100 CACHEJOIN)",
         "Pre-warmed LRU cache of Top-100 sellers (30-day lookback) with indexed MySQL INLJ fallback. Strictly obeys C3 (<=100 sellers). "
         "Achieved 38.14% seller hit ratio (266 DB lookups vs 291 Cold LRU-100 vs 430 Pure INLJ; total master lookups 627 vs 860). "
         "Rejected: Pure INLJ (860 DB lookups) and MESHJOIN (inefficient full scans for skewed daily traffic)."),
        ("R4 Data Quality Policy & Reconciliation",
         "100% event-level audit in dq_event_audit: 1,565 LOADED (including 2 purchase events with imputed 'unknown' category), "
         "4 REJECTED (canceled voucher purchases with 0 items), 4 QUARANTINED (2 carrier<purchase/approved inversions, 1 payment mismatch +4.77 BRL + its approval). "
         "Unexplained difference = 0 (C4 satisfied)."),
        ("R5 BI Dashboard & Balanced Scorecard",
         "Exported dashboard.json from live MySQL views: Daily GMV 58,236.05 BRL (AMBER vs 60,000), AOV 159.55 BRL (GREEN vs 150), "
         "Late Deliveries 6.23% (AMBER vs 5%), Median Approval 0.2825h (GREEN vs 0.30h), Returning Customers 2.19% (RED vs 5%). "
         "24-hour trend compares 7 Aug 2018 against the previous 3 Tuesdays (17 Jul, 24 Jul, 31 Jul 2018)."),
        ("R6 Automated Risk Alerts & False-Positive Estimation",
         "17 distinct orders alerted (4.59% <= 5% C5 budget): 6 SUSPICIOUS_PAYMENT (payment mismatch, 7-way split payment, >=1,000 BRL) "
         "with est. 4 FP (66.67% FPR via proxy ground truth) and 11 LATE_DELIVERY_RISK (carrier handoff <=1.0 day before estimated date) "
         "with 0 FP today (11/11 actually late; 9.09% FPR on 3-Tuesday backtest). Combined estimated FPR: 23.53% (4/17)."),
    ]
    for title, text in decisions:
        p = d.add_paragraph()
        r = p.add_run(title + ": ")
        r.bold = True
        p.add_run(text)

    d.add_picture(str(FIG_DIR / "cachejoin_and_lag_telemetry.png"), width=Inches(6.8))
    d.add_picture(str(FIG_DIR / "hourly_trend_comparison.png"), width=Inches(6.8))

    d.add_heading("3. Limitations & Future Work", level=1)
    for lim in [
        "Single-node MySQL & Python stack (C6) would require Kafka/Flink/Redis for 100x higher event throughput.",
        "Product catalog long-tail limits 100-item product LRU cache to 16.05% hit ratio vs 38.14% for sellers.",
        "Lack of chargeback/fraud ground truth in Olist limits suspicious-payment precision evaluation to proxy outcomes.",
        "Carrier-handoff late-delivery alerts maximize precision (100% today) at the expense of pre-handoff seller delay recall.",
    ]:
        d.add_paragraph(lim, style="List Bullet")

    d.save(str(docx_path))
    print(f"DOCX Design Report written to {docx_path}")


if __name__ == "__main__":
    build_pdf_report()
    build_docx_report()
