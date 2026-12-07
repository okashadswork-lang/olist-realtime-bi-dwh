# Olist Real-Time BI Data Warehouse

Real-Time Business Intelligence solution for the **Olist Brazilian E-Commerce Marketplace** (DS3003 Data Warehousing & Business Intelligence Lab).

## Architecture
- **Static Warehouse (`olist_rt_dwh`):** MySQL 8.0 Star Schema with conformed `dim_customer` (`customer_unique_id`), `dim_product` (English categories), `dim_seller`, `dim_date`, and `kpi_targets`.
- **Real-Time Ingestion (ERDC + 1-Min Microbatch):** Replays 1,573 chronological events from `2018-08-07` into `rt_orders_today` and `rt_order_events_delta`, keeping `fact_orders_historical` read-only between 08:00 and 22:00.
- **Stream Join:** Warm-Start LRU-Bounded **CACHEJOIN** (max 100 sellers) with indexed MySQL INLJ fallback (`38.14%` seller hit ratio).
- **Data Quality & Reconciliation:** 100% event-level audit in `dq_event_audit` (`1,565 loaded + 4 rejected + 4 quarantined = 1,573`).
- **Automated Risk Alerts:** Rule-based `SUSPICIOUS_PAYMENT` and `LATE_DELIVERY_RISK` alerts (`17` distinct orders = `4.59% <= 5%` budget).

## Quick Start
```powershell
python etl_pipeline.py
```
