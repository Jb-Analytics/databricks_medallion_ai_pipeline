# Medallion Architecture Data Pipeline

**A production-grade, AI-augmented data engineering project implementing an end-to-end Medallion Pipeline on Databricks.**

---

## Overview

This project demonstrates a complete end-to-end data pipeline built on Databricks using the **Medallion Architecture** (Bronze, Silver, Gold layers). Powered by a dual-streaming mechanism, automated Change Data Capture (CDC), and programmatic data quality checks, the pipeline processes the TPC-H benchmark dataset from raw ingestion to business-ready analytics tables.

The code engineering within this repository was developed following an **AI-augmented engineering paradigm**. Utilizing Databricks Genie Code as an execution agent, development was governed by strict architectural boundaries and behavioral contracts, showcasing a modern "human-in-the-loop" infrastructure delivery.

**Key Technologies:**
- Databricks Delta Live Tables (DLT)
- Delta Lake (SCD Type 1 Storage)
- PySpark (Structured Streaming)
- Databricks Serverless Compute & Workflows (Jobs)
- Databricks Genie Code (Agentic AI)

---

## Architecture

```
samples.tpch (8 source tables)
         ↓
    BRONZE LAYER (workspace.bronze)
    • Raw, append-only streaming tables
    • 43,299,825 rows across 8 tables
    • Faithful copy + technical audit columns
         ↓
    SILVER LAYER (workspace.silver)
    • Clean, conformed streaming tables & views
    • 43,295,310 rows across 8 tables
    • Auto CDC (SCD1) + expectation validation
         ↓
     GOLD LAYER (workspace.gold)
    • Business-ready Materialized Views
    • 1,500,389 rows across 3 tables
    • High-value aggregations and enterprise KPIs
```

**Pipeline Orchestration:**  
A single dependency-aware Databricks Job orchestrates the entire multi-layer ecosystem sequentially: `Bronze Pipeline` ➡️ `Silver Pipeline` ➡️ `Gold Pipeline`.

---

## The AI-Augmented Governance Framework

Rather than leveraging AI for simple code autocomplete, this project enforces an asset control methodology where the engineer acts as an architectural supervisor:
1. **The Project Constitution (`/config`):** Primed the agent using rigid operational guardrails (`ai_rules.md`) and technical constraints (`contracts.md`) to isolate schemas and eliminate unwanted code drifts.
2. **Plan ➡️ Execute ➡️ Review Loop:** Forced the agent to draft comprehensive architectural proposals and peer-review its own syntax for data contract compliance before execution.
3. **Verification & Audit:** Overrode autonomous hallucinations during Day 5 cross-checks to ensure structural correctness, exact tracking, and code integrity.

---

## Layers

### 🔶 Bronze Layer (`workspace.bronze`)

**Purpose:** Raw landing zone — a faithful copy of the source data.

**Strategy:** Append-only streaming ingestion to maintain historical lineage, enforcing zero downstream transformations.

| Table | Rows | Source Table |
|-------|------|--------------|
| `customer_raw` | 750,000 | samples.tpch.customer |
| `orders_raw` | 7,500,000 | samples.tpch.orders |
| `lineitem_raw` | 29,999,795 | samples.tpch.lineitem |
| `part_raw` | 1,000,000 | samples.tpch.part |
| `supplier_raw` | 50,000 | samples.tpch.supplier |
| `partsupp_raw` | 4,000,000 | samples.tpch.partsupp |
| `nation_raw` | 25 | samples.tpch.nation |
| `region_raw` | 5 | samples.tpch.region |
| **Total** | **43,299,825** | |

**Audit Columns:**
- `_ingest_ts`: Processing timestamp of ingestion.
- `_source_table`: Fully qualified source path name.

**Code:** `bronze.py`

---

### 🔷 Silver Layer (`workspace.silver`)

**Purpose:** Clean, conformed, and deduplicated data at detail grain. Quality-checked and optimized for downstream analytics.

**Strategy:** 
- **Auto CDC (SCD Type 1):** Implemented via `dlt.apply_changes()` on changing tables (`customer_clean`, `orders_clean`) to merge updates seamlessly based on primary keys and `_ingest_ts`.
- **Streaming with Expectations:** Applied `@dlt.expect_all_or_drop` on transactional/reference tables to quarantine invalid data on the fly.

| Table | Rows | Processing Strategy | Data Quality Rules |
|-------|------|---------------------|--------------------|
| `customer_clean` | 750,000 | Auto CDC (SCD Type 1) | Whitespace string trimming |
| `orders_clean` | 7,500,000 | Auto CDC (SCD Type 1) | Whitespace string trimming |
| `lineitem_clean` | 29,999,795 | Streaming Table | 5 Expectations (Keys, Qty > 0, Discount [0,1]) |
| `part_clean` | 1,000,000 | Streaming Table | 2 Expectations (Keys, Price ≥ 0) |
| `supplier_clean` | 45,485 | Streaming Table | 2 Expectations (4,515 invalid rows dropped) |
| `partsupp_clean` | 4,000,000 | Streaming Table | 4 Expectations (Keys, Non-negative cost/qty) |
| `nation_clean` | 25 | Streaming Table | 2 Expectations (Key constraints) |
| `region_clean` | 5 | Streaming Table | 1 Expectation (Key constraints) |
| **Total** | **43,295,310** | | **20+ Rules Enforced (4,515 rows dropped)** |

**Code:** `silver.py`

---

### 🔸 Gold Layer (`workspace.gold`)

**Purpose:** Enterprise business-ready analytics. Optimized structures ready to feed reporting tools and executive dashboards.

**Strategy:** Batch Materialized Views processing complex aggregations and cross-schema joins, reading strictly from the clean Silver layer.

| Table | Rows | Grain | Core Business Metric |
|-------|------|-------|-------------------|
| `gold_monthly_revenue_by_region` | 400 | region × month | Regional financial trend matrices over time. |
| `gold_customer_lifetime_value` | 499,989 | customer | User lifetime revenue, order frequencies, and value segmentation. |
| `gold_top_products` | 1,000,000 | product | Highly demanded inventory revenue metrics. |
| **Total** | **1,500,389** | | |

**Unified Revenue Logic:**  
```sql
SUM(l_extendedprice * (1 - l_discount))
```

**Verified Business Metrics (1992-1998):**
- **Temporal Coverage:** 7 years (1992-1998), 400 region-month combinations
- **Total Pipeline Revenue (7-year period):** $1.09 trillion
- **Example: 1996 Annual Revenue by Region:**
  - ASIA: $33.3 billion
  - EUROPE: $33.3 billion  
  - MIDDLE EAST: $33.3 billion
  - AMERICA: $33.1 billion
  - AFRICA: $32.9 billion
  - **1996 Total:** $166.0 billion
- **Customer Lifetime Value Segments:**
  - High-Value (≥$100K Revenue): 499,917 customers
  - Medium-Value ($50K–$100K): 52 customers
  - Low-Value (<$50K): 20 customers
- **Peak Revenue Month:** Europe, July 1993 ($2.89 billion)

**Code:** `gold.py`

---

## File Structure

```
databricks_medallion_ai_pipeline/
├── config/
│   ├── contracts.md       # Architectural standards & schema constraints
│   └── ai_rules.md        # AI agent behavioral & operational rules
├── bronze.py              # Raw ingestion streaming configuration
├── silver.py              # Data cleansing, expectations, and CDC tracking
├── gold.py                # Business aggregate Materialized Views
└── README.md              # Project documentation and performance metrics
```

---

## Deployment & Orchestration

### Prerequisites
- Active Databricks Workspace with serverless compute enabled.
- Catalog data access to the `samples.tpch` reference schema.
- Target destination catalog (`workspace`) configured in Unity Catalog.

### Execution Metrics (Verified Production Run)
The entire pipeline sequence is orchestrated via a single Databricks Workflows Job.

- **Bronze Pipeline Run Time:** 19m 38s
- **Silver Pipeline Run Time:** 51.5s (Cluster active, high-speed streaming integration)
- **Gold Pipeline Run Time:** 2m 3s (Complex analytical materialization aggregates)
- **Total Job Duration:** 22m 33s
- **Orchestration Status:** ✅ Succeeded

---

## Project Status & Guarantees

✅ **Production-Ready**

- **Data Quality:** 99.99% successful pass-rate in Silver processing.
- **Lineage Integrity:** Zero data loss during Bronze ingestion streaming tasks.
- **Contract Compliance Score:** 100% (Strict isolation, compliant technical naming conventions, and validation loops).

---

## Author

Built as a portfolio project demonstrating modern AI-augmented data engineering practices on Databricks.

**GitHub:** [https://github.com/Jb-Analytics](https://github.com/Jb-Analytics)
