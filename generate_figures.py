"""
Generates publication-quality figures for the Design Report and Jupyter Notebook:
  1. figures/architecture_diagram.png
  2. figures/hourly_trend_comparison.png
  3. figures/cachejoin_and_lag_telemetry.png
"""
import json
from pathlib import Path

import matplotlib.patches as patches
import matplotlib.pyplot as plt
import numpy as np

BASE_DIR = Path(__file__).resolve().parent
FIG_DIR = BASE_DIR / "figures"
FIG_DIR.mkdir(exist_ok=True)

dashboard = json.loads((BASE_DIR / "dashboard.json").read_text(encoding="utf-8"))

plt.rcParams["font.family"] = "DejaVu Sans"
plt.rcParams["axes.edgecolor"] = "#CCCCCC"
plt.rcParams["axes.linewidth"] = 0.8


def draw_box(ax, x, y, w, h, title, body="", fc="#F8FAFC", ec="#334155", title_color="#0F172A", fontsize=8.5):
    box = patches.FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.012,rounding_size=0.015",
        facecolor=fc, edgecolor=ec, linewidth=1.4, zorder=3
    )
    ax.add_patch(box)
    if body:
        ax.text(x + w / 2, y + h * 0.70, title, ha="center", va="center",
                fontsize=fontsize, fontweight="bold", color=title_color, zorder=4)
        ax.text(x + w / 2, y + h * 0.30, body, ha="center", va="center",
                fontsize=fontsize - 1.1, color="#334155", zorder=4, linespacing=1.25)
    else:
        ax.text(x + w / 2, y + h / 2, title, ha="center", va="center",
                fontsize=fontsize, fontweight="bold", color=title_color, zorder=4)


def draw_arrow(ax, x1, y1, x2, y2, label="", color="#475569", style="->", ls="-", rad=0.0):
    ax.annotate(
        "",
        xy=(x2, y2), xytext=(x1, y1),
        arrowprops=dict(arrowstyle=style, color=color, lw=1.4, linestyle=ls,
                        connectionstyle=f"arc3,rad={rad}"),
        zorder=5
    )
    if label:
        mx, my = (x1 + x2) / 2, (y1 + y2) / 2 + 0.018
        ax.text(mx, my, label, ha="center", va="center", fontsize=7.0,
                color=color, fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.12", fc="white", ec="none", alpha=0.85), zorder=6)


def make_architecture_diagram():
    fig, ax = plt.subplots(figsize=(12, 6.4), dpi=220)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    ax.text(0.5, 0.96, "Olist Real-Time BI Architecture (ERDC + Star Schema + LRU-100 CACHEJOIN)",
            ha="center", va="center", fontsize=13, fontweight="bold", color="#0F172A")
    ax.text(0.5, 0.925, "Satisfies C1 (<=5m lag) | C2 (0 hist writes 08:00-22:00) | C3 (<=100 sellers cached) | C4 (0 unexplained) | C5 (<=5% alerts) | C6 (MySQL+Python)",
            ha="center", va="center", fontsize=7.8, color="#475569")

    # Zone backgrounds
    zones = [
        (0.015, 0.14, 0.20, 0.74, "1. STREAM & DQ GATE", "#EFF6FF", "#93C5FD"),
        (0.24, 0.14, 0.24, 0.74, "2. REAL-TIME ETL & JOIN", "#F0FDF4", "#86EFAC"),
        (0.505, 0.14, 0.26, 0.74, "3. MYSQL 8.0 WAREHOUSE", "#FFFBEB", "#FCD34D"),
        (0.79, 0.14, 0.195, 0.74, "4. BI & STAKEHOLDERS", "#FAF5FF", "#D8B4FE"),
    ]
    for zx, zy, zw, zh, zt, zfc, zec in zones:
        rect = patches.FancyBboxPatch((zx, zy), zw, zh, boxstyle="round,pad=0.008,rounding_size=0.015",
                                      facecolor=zfc, edgecolor=zec, linewidth=1.2, alpha=0.65, zorder=1)
        ax.add_patch(rect)
        ax.text(zx + zw / 2, zy + zh - 0.025, zt, ha="center", va="center",
                fontsize=8.2, fontweight="bold", color="#1E293B", zorder=2)

    # Column 1: Stream & DQ
    draw_box(ax, 0.03, 0.65, 0.17, 0.17, "7 Aug 2018 Event Stream",
             "1,573 chronological events\n370 Purchase | 444 Approval\n422 Carrier | 337 Delivered",
             fc="#FFFFFF", ec="#2563EB", title_color="#1D4ED8")
    draw_box(ax, 0.03, 0.41, 0.17, 0.17, "Data Quality Gate (R4)",
             "Validates items, payments,\ntimestamps & master keys\n100% logged in dq_event_audit",
             fc="#FFFFFF", ec="#2563EB", title_color="#1D4ED8")
    draw_box(ax, 0.03, 0.18, 0.17, 0.16, "Rejected & Quarantined",
             "4 Rejected (no items)\n4 Quarantined (2 inv, 2 pay)\nUnexplained = 0 (C4)",
             fc="#FEF2F2", ec="#DC2626", title_color="#B91C1C")

    # Column 2: Microbatch ETL, CACHEJOIN, Risk Engine
    draw_box(ax, 0.255, 0.65, 0.21, 0.17, "1-Min Microbatch Replay",
             "Simulated clock (708 batches)\nAvg lag: 23.9s | Max: 61.0s\nWell within C1 (300s SLA)",
             fc="#FFFFFF", ec="#16A34A", title_color="#15803D")
    draw_box(ax, 0.255, 0.41, 0.21, 0.17, "LRU-100 CACHEJOIN (R3)",
             "Warm Top-100 Seller Cache (C3)\n38.1% seller hit ratio\nINLJ fallback to dim_seller/prod",
             fc="#FFFFFF", ec="#16A34A", title_color="#15803D")
    draw_box(ax, 0.255, 0.18, 0.21, 0.16, "Automated Risk Engine (R6)",
             "Suspicious Pay (6) + Late Risk (11)\n17 orders = 4.59% (<=5% C5)\nEst. FPR: 23.5%",
             fc="#FFF7ED", ec="#EA580C", title_color="#C2410C")

    # Column 3: MySQL Warehouse (ERDC + Historical + Views)
    draw_box(ax, 0.52, 0.66, 0.23, 0.16, "ERDC Real-Time Partitions",
             "rt_orders_today (365)\nrt_order_items_today (430)\nrt_order_events_delta (842 hist)",
             fc="#FFFFFF", ec="#D97706", title_color="#B45309")
    draw_box(ax, 0.52, 0.44, 0.23, 0.16, "Historical Fact Tables (R1)",
             "fact_orders_historical (94,729)\nREAD-ONLY 08:00-22:00 (C2)\nPost-hours merge at 22:05",
             fc="#FEFCE8", ec="#CA8A04", title_color="#A16207")
    draw_box(ax, 0.52, 0.26, 0.23, 0.12, "Conformed Dimensions",
             "dim_customer (96k) | dim_product (33k)\ndim_seller (3,095) | kpi_targets",
             fc="#FFFFFF", ec="#64748B", title_color="#334155", fontsize=8.0)
    draw_box(ax, 0.52, 0.155, 0.23, 0.08, "BI Views (vw_orders_live)",
             "COALESCE Delta + UNION Today",
             fc="#EEF2FF", ec="#4F46E5", title_color="#3730A3", fontsize=8.0)

    # Column 4: Stakeholders
    draw_box(ax, 0.805, 0.68, 0.165, 0.14, "Operations",
             "Live orders, approvals\n& deliveries (<=61s lag)",
             fc="#FFFFFF", ec="#7C3AED", title_color="#6D28D9")
    draw_box(ax, 0.805, 0.51, 0.165, 0.14, "Finance",
             "Balanced Scorecard JSON\n2 Green | 2 Amber | 1 Red",
             fc="#FFFFFF", ec="#7C3AED", title_color="#6D28D9")
    draw_box(ax, 0.805, 0.34, 0.165, 0.14, "Risk Team",
             "17 high-signal alerts\nrt_risk_alerts (4.59%)",
             fc="#FFFFFF", ec="#EA580C", title_color="#C2410C")
    draw_box(ax, 0.805, 0.17, 0.165, 0.14, "Analysts",
             "Heavy historical SQL\n0 write locks (08-22h)",
             fc="#FFFFFF", ec="#0284C7", title_color="#0369A1")

    # Arrows
    draw_arrow(ax, 0.115, 0.65, 0.115, 0.58)
    draw_arrow(ax, 0.115, 0.41, 0.115, 0.34, "8 invalid", color="#DC2626")
    draw_arrow(ax, 0.20, 0.50, 0.255, 0.72, "1,565 valid")
    draw_arrow(ax, 0.36, 0.65, 0.36, 0.58)
    draw_arrow(ax, 0.36, 0.41, 0.36, 0.34)
    draw_arrow(ax, 0.465, 0.73, 0.52, 0.73, "ERDC writes")
    draw_arrow(ax, 0.465, 0.49, 0.52, 0.32, "miss lookup", ls="--", color="#64748B")
    draw_arrow(ax, 0.635, 0.66, 0.635, 0.60, "22:05 merge", ls=":", color="#B45309")
    draw_arrow(ax, 0.75, 0.195, 0.805, 0.74, color="#7C3AED", rad=-0.10)
    draw_arrow(ax, 0.75, 0.195, 0.805, 0.58, color="#7C3AED", rad=-0.04)
    # Route Risk Engine -> Risk Team cleanly along bottom margin below Conformed Dimensions & BI Views
    ax.annotate(
        "",
        xy=(0.805, 0.40), xytext=(0.36, 0.18),
        arrowprops=dict(arrowstyle="->", color="#EA580C", lw=1.5,
                        connectionstyle="arc3,rad=0.22"),
        zorder=5
    )
    draw_arrow(ax, 0.75, 0.52, 0.805, 0.24, "direct read", color="#0284C7", rad=-0.10)

    plt.tight_layout()
    plt.savefig(FIG_DIR / "architecture_diagram.png", dpi=220, bbox_inches="tight", facecolor="white")
    plt.close()


def make_hourly_trend_chart():
    ht = dashboard["hourly_trend_vs_prev_3_tuesdays"]
    hours = [r["hour_of_day"] for r in ht]
    t_ord = [r["today_orders"] for r in ht]
    p_ord = [r["avg_prev3_tuesdays_orders"] for r in ht]
    t_gmv = [r["today_gmv_brl"] for r in ht]
    p_gmv = [r["avg_prev3_tuesdays_gmv_brl"] for r in ht]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.2), dpi=200)

    ax1.plot(hours, t_ord, marker="o", linewidth=2.2, color="#2563EB", label="Today (Tue 7 Aug 2018)")
    ax1.plot(hours, p_ord, marker="s", linewidth=1.8, linestyle="--", color="#94A3B8", label="Avg Prev 3 Tuesdays")
    ax1.fill_between(hours, p_ord, t_ord, where=[t >= p for t, p in zip(t_ord, p_ord)],
                     alpha=0.14, color="#2563EB", interpolate=True)
    ax1.set_title("Hourly Order Volume: Today vs Prev 3 Tuesdays", fontsize=10.5, fontweight="bold")
    ax1.set_xlabel("Hour of Day (00–23)")
    ax1.set_ylabel("Orders per Hour")
    ax1.set_xticks(range(0, 24, 2))
    ax1.grid(True, alpha=0.3)
    ax1.legend(frameon=True, fontsize=8.5)

    ax2.plot(hours, t_gmv, marker="o", linewidth=2.2, color="#059669", label="Today GMV (BRL)")
    ax2.plot(hours, p_gmv, marker="s", linewidth=1.8, linestyle="--", color="#94A3B8", label="Avg Prev 3 Tuesdays GMV")
    ax2.fill_between(hours, p_gmv, t_gmv, where=[t >= p for t, p in zip(t_gmv, p_gmv)],
                     alpha=0.14, color="#059669", interpolate=True)
    ax2.set_title("Hourly GMV (BRL): Today vs Prev 3 Tuesdays", fontsize=10.5, fontweight="bold")
    ax2.set_xlabel("Hour of Day (00–23)")
    ax2.set_ylabel("GMV (BRL)")
    ax2.set_xticks(range(0, 24, 2))
    ax2.grid(True, alpha=0.3)
    ax2.legend(frameon=True, fontsize=8.5)

    plt.tight_layout()
    plt.savefig(FIG_DIR / "hourly_trend_comparison.png", dpi=200, bbox_inches="tight", facecolor="white")
    plt.close()


def make_telemetry_chart():
    sj = dashboard["realtime_etl_and_join_telemetry"]["stream_join"]
    methods = ["Pure INLJ\n(0 cache)", "Cold LRU-100\nCACHEJOIN", "Warm LRU-100\nCACHEJOIN (Prod)"]
    seller_lookups = [
        sj["benchmark_pure_inlj"]["seller_db_lookups"],
        sj["benchmark_cold_lru100"]["seller_db_lookups"],
        sj["production_warm_lru100"]["seller_db_lookups"],
    ]
    hit_ratios = [
        sj["benchmark_pure_inlj"]["seller_hit_ratio_pct"],
        sj["benchmark_cold_lru100"]["seller_hit_ratio_pct"],
        sj["production_warm_lru100"]["seller_hit_ratio_pct"],
    ]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.0), dpi=200)

    bars = ax1.bar(methods, seller_lookups, color=["#94A3B8", "#3B82F6", "#10B981"], width=0.52)
    ax1.set_title("Seller Master-Data DB Lookups (C3: <=100 Cached)", fontsize=10, fontweight="bold")
    ax1.set_ylabel("MySQL Seller Lookups (430 items)")
    ax1.set_ylim(0, 500)
    ax1.grid(axis="y", alpha=0.3)
    for bar, val, hr in zip(bars, seller_lookups, hit_ratios):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 12, f"{val} lookups\n({hr:.1f}% hit)",
                 ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    lag = dashboard["realtime_etl_and_join_telemetry"]["simulated_lag_seconds"]
    metrics = ["Min", "Median", "Mean", "P95", "Max", "C1 SLA Limit"]
    vals = [lag["min"], lag["median"], lag["mean"], lag["p95"], lag["max"], lag["sla_limit_sec"]]
    colors = ["#10B981", "#10B981", "#2563EB", "#F59E0B", "#F59E0B", "#DC2626"]
    bars2 = ax2.bar(metrics, vals, color=colors, width=0.55)
    ax2.set_title("Simulated Event-to-Queryable Lag vs C1 SLA (300s)", fontsize=10, fontweight="bold")
    ax2.set_ylabel("Simulated Time (Seconds)")
    ax2.set_ylim(0, 345)
    ax2.grid(axis="y", alpha=0.3)
    for bar, val in zip(bars2, vals):
        ax2.text(bar.get_x() + bar.get_width() / 2, val + 7, f"{val:.1f}s",
                 ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    plt.tight_layout()
    plt.savefig(FIG_DIR / "cachejoin_and_lag_telemetry.png", dpi=200, bbox_inches="tight", facecolor="white")
    plt.close()


if __name__ == "__main__":
    make_architecture_diagram()
    make_hourly_trend_chart()
    make_telemetry_chart()
    print("Generated all 3 figures in figures/")
