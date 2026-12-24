# Olist E-commerce Analytics — Medallion Lakehouse on Databricks

End-to-end data engineering platform built on the **Olist Brazilian
E-commerce public dataset** (~100k orders, 2016–2018). The project implements
the complete Medallion Architecture (**Landing → Bronze → Silver → Gold**) on
Databricks using Unity Catalog, Volumes, Auto Loader, Lakeflow Spark
Declarative Pipelines (SDP), Delta Lake, Databricks Metric Views, and AI/BI
Dashboards — taking roughly 1.3 million raw records from per-source files to a
validated, six-page executive analytics dashboard.

Every layer has been **built, executed, and validated end-to-end**: pipeline
updates completed, row counts reconciled against known benchmarks, data-quality
rules verified, and dashboard figures cross-checked against the KPI catalog.

## Architecture Overview

```mermaid
flowchart LR
    subgraph LANDING["Landing - Unity Catalog Volume"]
        RAW["raw_files/<br/>9 per-source folders<br/>Parquet / JSON / CSV"]
    end
    subgraph BRONZE["Bronze - raw truth"]
        ST["9 Streaming Tables<br/>(Auto Loader in SDP)"]
    end
    subgraph SILVER["Silver - cleansed + governed"]
        CL["9 Cleansed Tables"]
        Q["9 Quarantine Tables"]
        DQ["2 DQ Governance Tables<br/>(PK uniqueness, FK integrity)"]
    end
    subgraph GOLD["Gold - dimensional model"]
        DIMS["9 Dimensions<br/>(incl. SCD2 dim_customer)"]
        FACTS["4 Fact Tables"]
    end
    MV["4 Databricks Metric Views<br/>(semantic schema)"]
    DASH["AI/BI Dashboard<br/>(6 pages, 14 datasets)"]
    RAW --> ST --> CL
    CL -. rejected rows .-> Q
    CL --> DQ
    CL --> DIMS
    CL --> FACTS
    DIMS --> FACTS
    FACTS --> MV --> DASH
```

## What Was Built

| Layer | Contents | Status |
|---|---|---|
| Landing | `raw_files` volume — one dedicated folder per source (9 folders) | Verified |
| Bronze | 9 streaming tables via Auto Loader (`bronze_ingestion.py`) | Materialized & validated |
| Silver | 9 cleansed tables + 9 quarantine companions + 2 DQ governance tables | Materialized & validated |
| Gold | 9 dimensions + 4 facts (galaxy schema) + KPI results table | Materialized & validated |
| KPI Layer | 33 KPIs across 6 business domains, benchmark-validated | Validated (9/9 PASS) |
| Semantic Layer | 4 Metric Views + column comments on gold facts | Deployed & reconciled |
| Dashboard | "Olist Analytics" — 6 pages, 14 datasets, global filter framework | Built |
| Documentation | 17-chapter technical documentation + 3 documentation notebooks | Complete |

## Repository Structure

```text
databricks-retail-lakehouse/
│
├── README.md                          # This file
├── OLIST_PROJECT_COMPLETE_DOCUMENTATION.md  # 17-chapter technical documentation
│
├── 00_setup/                          # Idempotent UC + volume + folder setup
│
├── 03_configuration/                 # Shared modules (importable by SDP + notebooks)
│   ├── project_config.py            # Single Source of Truth (all names, paths, rules)
│   ├── pipeline_helpers.py          # Generic silver helpers (no DLT decorators)
│   ├── gold_helpers.py              # Generic gold/star-schema helpers
│   └── README.md
│
├── pipeline_medallion_architecture/  # SDP pipeline sources (.py only)
│   ├── bronze/
│   │   └── bronze_ingestion.py      # 9 Auto Loader streams, one per source folder
│   ├── silver/                      # One silver table = one file (incl. its quarantine)
│   │   ├── silver_orders.py
│   │   ├── silver_order_items.py
│   │   ├── silver_order_payments.py
│   │   ├── silver_order_reviews.py
│   │   ├── silver_customers.py
│   │   ├── silver_products.py
│   │   ├── silver_sellers.py
│   │   ├── silver_geolocation.py
│   │   ├── silver_category_translation.py
│   │   ├── silver_dq_pk_uniqueness.py  # DQ governance checks
│   │   └── silver_dq_fk_integrity.py
│   └── gold/                        # Dimensional model (galaxy schema)
│       ├── dim_date.py              # 9 dimensions ...
│       ├── dim_customer.py          # SCD Type 2 (durable customer identity)
│       ├── dim_seller.py · dim_product.py · dim_category.py
│       ├── dim_geography.py · dim_review.py
│       ├── dim_order_status.py · dim_payment_type.py
│       └── fact_order.py · fact_order_item.py
│           · fact_order_payment.py · fact_seller_order.py
│
├── 05_data_quality/                  # Interactive profiling notebooks (1 → 3)
├── 06_documentation/                 # Architecture, data dictionary, pipeline docs
├── 07_kpi_layer/                     # 33-KPI catalog computation & validation
├── 08_semantic_layer/                # Column comments + 4 Metric View DDLs
└── 09_dashboards/dashboard.lvdash.json  # "Olist Analytics" AI/BI dashboard
```

**File-format strategy:** everything executed by the SDP pipeline stays in
valid `.py` modules; exploratory, analytical, and documentary work lives in
native Databricks notebooks (`.ipynb`). No hardcoded absolute paths anywhere in
pipeline sources — all configuration flows from `project_config.py`.

## Medallion Layers

### Landing — Raw Files Volume

Each of the nine source files lives in its own folder under
`/Volumes/olist_ecommerce_catalog/landing/raw_files/`, isolating file formats
and preventing cross-file interference. Parquet sources keep their native
schema; **CSV and JSON are ingested as all-string** ("raw truth") so no type is
guessed at ingestion — zip-code leading zeros survive intact and Silver owns
all casting.

### Bronze — Ingestion

A single SDP source (`bronze_ingestion.py`) declares nine Auto Loader
streaming tables, each reading only its dedicated folder, with schema
evolution, rescued-data columns, and ingestion metadata (source file, ingest
timestamp) for full lineage back to the raw file.

### Silver — Cleansing & Governance

One Silver table per source, one file per table (mandatory architecture
rule). Each file defines the table's SDP materialized view, its data-quality
expectations, **and its quarantine companion** — rejected rows are captured
with the violated rule names plus the full record as JSON, using the exact same
cleansing logic as the accepted rows. Bronze always retains the raw row as
well, so nothing is ever lost.

### Gold — Dimensional Model

A **galaxy (constellation) schema** — the source grains (orders, order items,
payments, reviews) cannot be merged into a single star, so four conformed
facts share nine dimensions:

| Table | Rows | Notes |
|---|---|---|
| `dim_customer` | 96,352 | SCD Type 2 over 96,096 unique customers |
| `dim_review` | 99,224 | Review score distribution |
| `dim_geography` | 19,178 | City / state / zip-prefix coordinates |
| `dim_product` | 32,951 | Categories incl. English translation |
| `dim_seller` | 3,095 | Seller geography |
| `dim_date` | 1,316 | Calendar, role-playing dates |
| `dim_category` / `dim_order_status` / `dim_payment_type` | 72 / 8 / 5 | Conformed reference dimensions |
| `fact_order_item` | 112,650 | Sales grain |
| `fact_order` | 99,441 | Order-lifecycle grain |
| `fact_order_payment` | 103,886 | Payment grain (99,440 paid orders) |
| `fact_seller_order` | 100,010 | Seller-order-pair grain |

Surrogate keys use `xxhash64`; null foreign keys resolve to the unknown member
(-1) pattern; `dim_customer` tracks changes over time via SCD2 with a
2999-12-31 sentinel for current versions.

## Data Quality Framework

Three severity tiers across Silver:

* **Critical** — drop + quarantine (e.g., malformed zips, invalid dates)
* **Warning** — monitored, row retained
* **Informational** — PK uniqueness and FK integrity captured as queryable
  governance tables

Executed results: 0 primary-key duplicates, 0 foreign-key orphans (except 13
categories without a translation), 26 CSV parse fragments quarantined from
reviews, and 261,831 exact geolocation duplicates removed.

## KPI Layer

`07_kpi_layer/01_kpi_catalog_validation.ipynb` computes **33 KPIs in six
domains** (Sales & Revenue, Order Fulfillment, Payments, Reviews/CSAT,
Customers, Sellers) into `gold.kpi_catalog_results`, with 9/9 hard benchmarks
passing — including the headline figures:

| Metric | Value |
|---|---|
| Total sales | R$ 13,591,643.70 |
| Total freight | R$ 2,251,909.54 |
| Total payments | R$ 16,008,872.12 |
| On-time delivery rate | 91.9% |
| Repeat-customer rate | 3.12% (2,997 / 96,096) |

## Semantic Layer — Metric Views

Four governed **Databricks Metric Views** in the `semantic` schema give BI and
Genie a single, governed definition of every measure: `mv_sales`,
`mv_order_fulfillment`, `mv_seller_performance`, `mv_payments`. All joins are
`many_to_one` with `at_most_one_match` guarantees, and every measure was
reconciled exactly against raw gold SQL before deployment. Column comments on
the gold fact tables complete the semantic metadata.

## Dashboard

The **"Olist Analytics"** AI/BI dashboard (`09_dashboards/dashboard.lvdash.json`)
spans six pages — Executive Overview, Sales & Revenue, Customer Analytics,
Product & Seller, Delivery & Logistics, Customer Experience — with 14 datasets
and a consistent header + global-filter + KPI-card layout. Dashboard figures
are sourced from the metric views and KPI catalog, so they reconcile with the
underlying tables.

## Key Engineering Decisions

* **Single Source of Truth** — every name, path, and business rule defined
  exactly once in `project_config.py`; nothing duplicated in sources.
* **Quarantine logic lives beside its table** — same file, same cleansing
  logic, so accepted and rejected rows can never drift apart.
* **All-string CSV/JSON ingestion** — type casting is a Silver responsibility.
* **Galaxy schema over forced single star** — grains differ, and merging them
  would double-count; four conformed facts preserve correctness.
* **Validated, not assumed** — every number above was cross-checked against
  benchmarks at each layer (dry runs, DQ notebooks, KPI reconciliation).

## Reproducing the Project

1. Run `00_setup/00_project_setup.ipynb` (idempotent) to create the catalog,
   schemas, and volumes.
2. Upload the nine raw files — each into its own folder under
   `/Volumes/olist_ecommerce_catalog/landing/raw_files/<source_name>/`
   (exact names in `03_configuration/project_config.py`).
3. Run the `05_data_quality` notebooks in order to profile the data.
4. Start the **Olist Medallion Pipeline** (SDP, serverless) — the update
   builds bronze streaming tables, then silver tables with quarantines and DQ
   governance, then the gold dimensional model.
5. Run `07_kpi_layer/01_kpi_catalog_validation.ipynb` to compute and validate
   the 33 KPIs.
6. Run the `08_semantic_layer` notebooks to deploy column comments and the
   four metric views.
7. Open the dashboard in `09_dashboards/` and publish it to your workspace.

## Documentation

* `OLIST_PROJECT_COMPLETE_DOCUMENTATION.md` — 17-chapter complete technical
  documentation: dataset analysis, architecture, per-layer design, DQ results,
  dimensional model, KPI catalog, metric views, execution history, challenges
  & decisions, and future improvements.
* `06_documentation/` — architecture, data dictionary, and pipeline
  documentation notebooks.

## Future Improvements (Proposed)

Row tracking + deletion vectors on bronze, streaming (per-new-file) trigger
mode, Genie space over the metric views, and CI-based pipeline testing. See
Chapter 17 of the complete documentation for the full roadmap.

## Author

**Ahmed Nabil** — Data Engineering portfolio project. Built, executed, and
validated on Databricks (December 2026).