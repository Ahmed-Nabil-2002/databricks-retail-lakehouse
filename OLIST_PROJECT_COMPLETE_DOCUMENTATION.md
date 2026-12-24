# Olist E-commerce Analytics — Complete Technical Documentation

**Project:** Olist E-commerce Analytics — Medallion Lakehouse on Databricks  
**Platform:** Databricks (Unity Catalog + Lakeflow Spark Declarative Pipelines, serverless compute)  
**Workspace path:** `/Users/ahmednabil332002@gmail.com/olist_ecommerce_analytics`  
**Documentation date:** December 2026  
**Documentation status:** Complete reference for all implemented project phases (data profiling → medallion pipeline → dimensional model → KPI layer → semantic layer → dashboard)

---

## Table of Contents

1. [Project Overview](#chapter-1-project-overview)
2. [Dataset Analysis and Initial Exploration](#chapter-2-dataset-analysis-and-initial-exploration)
3. [Business Questions and Analytical Requirements](#chapter-3-business-questions-and-analytical-requirements)
4. [Databricks Environment and Project Setup](#chapter-4-databricks-environment-and-project-setup)
5. [Architecture and Data Flow](#chapter-5-architecture-and-data-flow)
6. [Bronze Ingestion](#chapter-6-bronze-ingestion)
7. [Silver Transformation](#chapter-7-silver-transformation)
8. [Data Quality Framework](#chapter-8-data-quality-framework)
9. [Dimensional Modeling](#chapter-9-dimensional-modeling)
10. [KPI Design](#chapter-10-kpi-design)
11. [Databricks Metric Views (Semantic Layer)](#chapter-11-databricks-metric-views-semantic-layer)
12. [Analytics, Dashboards and Genie](#chapter-12-analytics-dashboards-and-genie)
13. [Performance and Optimization](#chapter-13-performance-and-optimization)
14. [Pipeline Execution and Validation Results](#chapter-14-pipeline-execution-and-validation-results)
15. [Challenges and Technical Decisions](#chapter-15-challenges-and-technical-decisions)
16. [Final Results and Business Value](#chapter-16-final-results-and-business-value)
17. [Future Improvements](#chapter-17-future-improvements)
18. [Presentation Preparation Reference](#presentation-preparation-reference)

---

# Chapter 1: Project Overview

## 1.1 Project Background

Olist is a Brazilian e-commerce marketplace that connects small merchants (sellers) to customers across Brazil, with orders fulfilled through a network of logistics carriers. The public **Olist Brazilian E-commerce dataset** describes ~100k real orders placed between **September 2016 and October 2018**, together with their line items, payments, delivery milestones, customer reviews, products, sellers and geography.

This project turns that raw multi-file dataset into a governed, validated, analytics-ready **medallion lakehouse** on Databricks: raw files land in a Unity Catalog volume, are ingested incrementally by Auto Loader (Bronze), cleansed and quality-governed (Silver), reshaped into a Kimball-style dimensional model (Gold), measured by a 33-KPI catalog, made consumable through Unity Catalog **metric views**, and finally presented through an **AI/BI dashboard** ("Olist Analytics", 6 pages).

## 1.2 Problem Statement

Before this project, the Olist data existed as nine unrelated raw files of mixed formats (Parquet, JSON, CSV) with no schema guarantees, no referential guarantees and several well-known data traps:

* `customer_id` is **not a person** — it is one record per order; the true identity is `customer_unique_id`.
* Reviews are **order-level**, not item-level — joining reviews to order items multiplies rows.
* `review_id` is **not unique by itself**.
* Zip-code prefixes are strings with **leading zeros** that naive type inference destroys.
* The geolocation file contains **hundreds of thousands of duplicates** and many coordinates per zip prefix.
* The products file contains **misspelled column names** (`product_name_lenght`).
* A single fact grain cannot answer every question — sales, fulfillment, payments and seller performance each need a different grain.

The problem this project solves: **produce a single, trustworthy, self-describing analytical foundation** on which any question about sales, delivery, payments, reviews, customers or sellers can be answered correctly, reproducibly and with documented data quality.

## 1.3 Project Objectives

**Technical objectives** (all implemented and verified — see Chapter 14):

1. Ingest all 9 raw sources incrementally and exactly-once with **Auto Loader** into Bronze streaming tables inside one Lakeflow Spark Declarative Pipeline (SDP).
2. Build one cleansed Silver table per entity, each with its own **quarantine companion**, driven by a centralized DQ rule catalog.
3. Ship a validated **dimensional Gold model**: 4 fact tables + 9 conformed dimensions (galaxy schema) with deterministic surrogate keys, SCD Type 2 customers and point-in-time joins.
4. Compute and persist a **33-KPI catalog** with benchmark reconciliation (9/9 hard benchmarks PASS).
5. Deploy **4 Unity Catalog metric views** as a governed semantic layer, validated against the KPI benchmarks.
6. Deliver an **AI/BI dashboard** (6 pages, 25 counters, 25 charts, 30 filters) built on the metric views.

**Business objectives** (demonstrated via the implemented analytics — see Chapter 16):

1. **Revenue visibility** — product sales, freight and payments reconciled per grain (R$13,591,643.70 sales / R$2,251,909.54 freight / R$16,008,872.12 payments).
2. **Order monitoring** — status mix, delivery performance (91.88% on-time), canceled/unavailable tracking.
3. **Delivery analysis** — delivery days, delay vs estimate, per state and per month.
4. **Customer behaviour** — unique vs repeat customers (96,096 unique customers, 3.12% repeat rate), cohorts, order-value buckets.
5. **Seller evaluation** — revenue, tiers, order handover accountability.
6. **Payment reconciliation** — payment instrument mix and total reconciliation to order value.
7. **Review analysis** — CSAT (average score 4.09), coverage (49.8%), negative rate (14.5%), and the delivery-delay ↔ review-score relationship.

## 1.4 End-to-End Project Architecture (Summary)

The full architecture is documented in Chapter 5 with Mermaid diagrams. In one sentence:

> **Landing volume → Bronze (9 Auto Loader streaming tables) → Silver (9 cleansed materialized views + 9 quarantine companions + 2 DQ governance tables) → Gold (galaxy schema: 4 facts + 9 dims) → KPI catalog + 4 metric views → AI/BI dashboard — all inside one SDP pipeline except the KPI/semantic/dashboard phases.**

```mermaid
flowchart LR
    V[UC Volume landing.raw_files<br/>9 source folders] -->|Auto Loader<br/>9 streams| B[(Bronze<br/>9 streaming tables)]
    B -->|batch reads| S[(Silver<br/>9 cleansed MVs)]
    S -.->|critical violations| Q[(9 quarantine<br/>companions)]
    S -.->|informational| DQ[(PK uniqueness /<br/>FK integrity)]
    S --> G[(Gold<br/>4 facts + 9 dims)]
    G --> K[KPI catalog<br/>33 KPIs]
    G --> M[Semantic layer<br/>4 metric views]
    K --> DB[AI/BI Dashboard<br/>6 pages]
    M --> DB
```

## 1.5 What Was Built vs What Is Proposed

| Capability | Status |
|---|---|
| UC catalog/schemas/volume, per-source raw folders | **Implemented and verified** |
| Bronze Auto Loader ingestion (9 tables) | **Implemented and verified** (pipeline updates completed) |
| Silver cleansing + per-table quarantine + DQ governance tables | **Implemented and verified** |
| Gold galaxy model (4 facts + 9 dims), SCD2 customers, PIT joins | **Implemented and verified** (gold materialized via update `74a98cfb`) |
| 33-KPI catalog with benchmarks (`gold.kpi_catalog_results`) | **Implemented and verified** |
| 4 metric views in `semantic` schema | **Implemented and validated** |
| AI/BI dashboard "Olist Analytics" | **Implemented** (render-validated; **unpublished** by choice) |
| Genie space / conversational analytics | **Not implemented** (metric views contain Genie-oriented synonyms in preparation) |
| Row tracking, deletion vectors on Bronze, MERGE-based incremental Gold loads | **Proposed only** (Chapter 17) |

---

# Chapter 2: Dataset Analysis and Initial Exploration

## 2.1 Dataset Source and Description

**Source:** the well-known public *Olist Brazilian E-commerce Dataset* (a Kaggle dataset published by Olist, Brazil's largest department-store marketplace). It covers orders placed on Olist between **September 2016 and October 2018**, across the 27 Brazilian federal units.

The project uses **9 source files**, deliberately stored in a mixture of Parquet, JSON and CSV formats (a realistic multi-format landing scenario). Every file lives in **its own dedicated folder** inside the Unity Catalog volume `olist_ecommerce_catalog.landing.raw_files` — folder name equals the file stem (see Chapter 4).

## 2.2 Original Files, Purposes, and Record Counts

All counts below are the **expected rows** recorded in `03_configuration/project_config.py` (`SOURCES`), cross-verified during execution (source of truth: `pipeline_medallion_architecture/bronze/bronze_ingestion.py` + `03_configuration/project_config.py`).

| Source file | Format | Bronze table | Grain / purpose | Expected rows |
|---|---|---|---|---|
| `olist_geolocation_dataset.parquet` | Parquet | `bronze_geolocation` | One row per distinct coordinate point per zip-code prefix (lat/lng, city, state) | 1,000,163 |
| `olist_order_items_dataset.parquet` | Parquet | `bronze_order_items` | One row per order line item | 112,650 |
| `olist_orders_dataset.parquet` | Parquet | `bronze_orders` | One row per order + full lifecycle timestamps and status | 99,441 |
| `olist_products_dataset.json` | JSON | `bronze_products` | One row per product (contains misspelled column names) | 32,951 |
| `olist_sellers_dataset.json` | JSON | `bronze_sellers` | One row per seller with geographic attributes | 3,095 |
| `product_category_name_translation.json` | JSON | `bronze_category_translation` | One row per category: Portuguese → English name | 71 (config note: Silver keeps 72 rows including reserved members in Gold) |
| `olist_customers_dataset.csv` | CSV | `bronze_customers` | One row per **order-level** customer record | 99,441 |
| `olist_order_payments_dataset.csv` | CSV | `bronze_order_payments` | One row per payment instrument within an order | 103,886 |
| `olist_order_reviews_dataset.csv` | CSV (multiLine) | `bronze_order_reviews` | One row per review (order-level); comment messages can contain embedded newlines | 99,224 expected; **99,249 ingested** (+25 CSV parse fragments) |

## 2.3 Table Relationships (Entity Model of the Source Dataset)

```text
customers ──1:1──> orders ──1:N──> order_items ──N:1──> products ──N:1──> category_translation
                                       │
                                       └──N:1──> sellers
orders ──1:N──> order_payments
orders ──1:N──> order_reviews
geolocation  (loose link: zip_code_prefix shared with customers and sellers)
```

Grain statements (as documented in `05_data_quality/01_dataset_overview`):

* `orders`: one row per order (PK `order_id`).
* `order_items`: one row per line item — PK `(order_id, order_item_id)`.
* `order_payments`: one row per payment instrument — PK `(order_id, payment_sequential)`.
* `order_reviews`: one row per review — PK `(review_id, order_id)`; **`review_id` alone is not unique** (814 duplicate review_ids in the raw data).
* `customers`: one row per order-level record — **`customer_id` is not a person**; `customer_unique_id` is the true identity (96,096 people behind 99,441 records).
* `products` / `sellers`: one row per product / seller.
* `category_translation`: one row per category.
* `geolocation`: one row per distinct coordinate point per zip prefix; **no natural key**.

## 2.4 Initial Exploration and Schema Inspection

Exploration was performed by the read-only profiling notebook series `05_data_quality/` (1 → 2 → 3):

1. **`01_dataset_overview`** — inventories the nine raw folders/files via `dbutils.fs.ls`, prints per-source reader options and expected rows from the centralized config, and documents the entity model above. All reads are read-only; nothing is written.
2. **`02_data_profiling`** — profiles schemas, dtypes, null counts, distinct counts and per-table summaries against raw files.
3. **`03_data_quality_assessment`** — executes the seven known-issue checks described below (§2.6).

A deliberate reading strategy was validated during this phase and later codified in the Bronze design: **Parquet keeps its embedded native schema; CSV and JSON are read as ALL-STRING** so that no type guessing happens at ingestion (see Chapters 6 and 15 for the rationale — e.g. zip-code leading zeros survive as text).

## 2.5 Data Types Observed

| Source | Storage types | Notes |
|---|---|---|
| Parquet sources (geolocation, order_items, orders) | Native typed columns (doubles, timestamps-as-strings in places, decimals) | Authoritative reference schema |
| JSON sources (products, sellers, translation) | All STRING at ingestion | Casting owned by Silver |
| CSV sources (customers, payments, reviews) | All STRING at ingestion | Casting owned by Silver; monetary and timestamp casting is null-safe |

Silver standardization maps every business column to its analytical type: identifiers stay `STRING`, monetary amounts become `DECIMAL(12,2)`, counts and lengths become `INT`, all lifecycle timestamps become `TIMESTAMP`, zip prefixes become 5-character left-padded `STRING`, state codes become upper-cased 2-letter `STRING`.

## 2.6 Identified Data Quality Issues (from the actual profiling checks)

These are the **actual, executed checks** of `05_data_quality/03_data_quality_assessment` (numbers below are the executed results):

| # | Check | Finding | Influence on design |
|---|---|---|---|
| 1 | `customer_id` vs `customer_unique_id` | 99,441 order-level records → **96,096 distinct people**; repeat-purchase ratio **3.36%** at raw level (later corrected to **3.12%** on the validated model: 2,997/96,096) | Customer dimension keyed on the person (`customer_durable_key`) with **SCD Type 2** address history |
| 2 | `order_item_id` grain | Max 21 items per order, avg 1.14 | `order_item_id` = line number, not quantity; grain `(order_id, order_item_id)` preserved |
| 3 | Review grain & duplication risk | 99,249 review rows, **98,435 distinct review_ids (814 duplicates)**; joining reviews through items would add **29 phantom rows** | Reviews joined only at order level; composite PK `(review_id, order_id)` |
| 4 | Geolocation duplicates | 1,000,163 rows, **261,831 exact duplicates**; 19,015 distinct zip prefixes; up to 1,146 coordinates per prefix (avg 52.6) | Silver removes only exact duplicates; **centroid deferred to Gold** |
| 5 | Zip prefixes as 5-char strings | Leading zeros exist in the raw data | `lpad(...,5,'0')` standardization; values stored as STRING |
| 6 | Order lifecycle timestamps by status | Delivered orders with missing `order_approved_at` / carrier / customer dates (e.g. 14 delivered orders missing approval) | Warning-tier rules + `dq_*` flag columns, not rejection |
| 7 | Product categories without translation | Products whose category has no Portuguese→English entry (later quantified: **610 products / 1.85%** missing a category; **13 categories** without translation) | Informational FK integrity monitoring; products stay in Silver with a `dq_category_missing` flag |

Additional execution-time findings recorded in the project lessons: **26 quarantined** rows in order reviews (25 raw CSV parse fragments), 160 orders missing `order_approved_at` (0.16%), and ~840k geolocation rows rescued from quarantine after a regex fix (see Chapter 15).

## 2.7 How the Initial Analysis Influenced the Dimensional Model

Each profiling finding mapped directly to a modeling decision:

1. **Two customer identities → SCD Type 2 customer dimension** with a durable person key and a versioned address key, because a person's zip/state changes over time and facts must attribute geography *as of purchase time*.
2. **Order-level reviews → review dimension joined only at order grain**; `fact_order` and `fact_seller_order` carry the latest review per order, never the item fact.
3. **Multiple payment instruments per order → separate payment fact** at `(order_id, payment_sequential)` grain, aggregated per order for order-grain finance.
4. **Geolocation fan-out → dedicated geography dimension** keyed by the 5-char zip prefix, with all distinct coordinates retained in Silver and standardization deferred.
5. **Different analytical grains → galaxy schema with 4 facts** rather than one mega-fact (sales at item grain, fulfillment at order grain, payments at instrument grain, seller performance at order×seller grain) — see Chapter 9.
6. **Status-dependent missing timestamps → accumulating snapshot** with role-playing date keys and a `-2 Not Applicable` member for unreached milestones.

---

# Chapter 3: Business Questions and Analytical Requirements

## 3.1 How the Business Questions Were Identified

The project does not contain a standalone "business requirements" document. The analytical scope was defined from **two implemented, verifiable artifacts**:

1. The **KPI catalog** (`07_kpi_layer/01_kpi_catalog_validation`), which groups the analytical coverage into **6 domains — Sales & Revenue (9 KPIs), Order Fulfillment (8), Payments (5), Reviews/CSAT (4), Customers (3), Sellers (4)** — 33 KPIs in total.
2. The **AI/BI dashboard "Olist Analytics"** (6 pages), which gives each domain a page of counters and charts: *Executive Overview, Sales & Revenue, Customer Analytics, Product & Seller, Delivery & Logistics, Customer Experience*.

The business questions below are therefore **derived from the implemented KPI catalog and dashboard structure** — each question is the question a listed KPI (or page) actually answers. Nothing outside these artifacts is presented as a requirement.

## 3.2 The Business Questions (mapped to implemented analytics)

| # | Domain | Business question | Answered by (implemented) |
|---|---|---|---|
| 1 | Sales & Revenue | What is the total product revenue, and how does it trend month over month? | `total_sales_revenue`, `sales_monthly` (dashboard) |
| 2 | Sales & Revenue | How much freight do we charge, and how does it relate to product sales? | `total_freight_revenue`, `freight_to_sales_ratio` (16.6%) |
| 3 | Sales & Revenue | What is the total order value including freight (GMV)? | `total_gmv` (R$15,843,553.24 = price + freight) |
| 4 | Sales & Revenue | What is the average order value and average item price? | `avg_order_value` (R$160.99), `avg_item_price` (R$120.65) |
| 5 | Sales & Revenue | How many items and distinct products do we sell? | `items_sold` (112,650), `distinct_products_sold` (16,503) |
| 6 | Sales & Revenue | Which product categories and regions drive revenue? | `mv_sales` dimensions (category, customer/seller state/region); dashboard charts |
| 7 | Order Fulfillment | How many orders flow through, and what share is delivered vs canceled/unavailable? | `total_orders` (99,441), `delivered_rate` (97.6%), `canceled_or_unavailable_rate` (0.63%) |
| 8 | Order Fulfillment | What share of delivered orders arrives on time, and how long does delivery take? | `on_time_delivery_rate` (91.88%), `avg_delivery_days` (12.56 days) |
| 9 | Order Fulfillment | How accurate are the estimated delivery dates, and how does the order progress through approval, carrier handover and delivery? | `avg_estimated_delivery_days` (23.74), `avg_delivery_delay_days` (−11.18, i.e. early), `avg_approval_hours` (10.42) |
| 10 | Payments | How do customers pay (credit card vs boleto vs voucher vs debit)? | `credit_card_value_share` (78.3%), `boleto_value_share` (17.9%) |
| 11 | Payments | Do customers use installments, vouchers, or multiple payment instruments per order? | `avg_payment_installments` (2.93), `voucher_usage_rate` (3.9%), `avg_payments_per_order` (1.04) |
| 12 | Payments | Do payment values reconcile with order values? | `total_payment_value` (R$16,008,872.12) vs order-value aggregates — reconciliation built into the KPI notebook |
| 13 | Reviews / CSAT | How satisfied are customers (average review score)? | `avg_review_score` (4.09 / 5) |
| 14 | Reviews / CSAT | What share of orders receives a review, and what share of reviews is negative? | `review_coverage_rate` (49.8%), `negative_review_rate` (14.5%) |
| 15 | Reviews / CSAT | Do delivery delays drive bad reviews? | Dashboard `review_delay` chart (review score vs delivery delay), built on `fact_order` |
| 16 | Customers | How many unique customers exist, and how many order more than once? | `unique_customers` (96,096), `repeat_customer_rate` (3.12%) |
| 17 | Customers | What is the average number of orders per customer, and what do order-value buckets / acquisition cohorts look like? | `avg_orders_per_customer` (1.03); dashboard cohort & buckets charts (`dim_customer.first_purchase_cohort`, `customer_type`) |
| 18 | Sellers | How many sellers are active, and what is the average revenue per seller? | `active_sellers` (3,095), `avg_revenue_per_seller` (R$4,391.48) |
| 19 | Sellers | Which sellers drive volume, and are sellers late handing orders to carriers? | `seller_volume_tier` (dim_seller), `is_handover_late` (fact_seller_order) |
| 20 | Sellers | How often are orders split across multiple sellers? | `multi_seller_order_rate` (1.30%) |

## 3.3 Why These Questions Matter

Each domain addresses a distinct business process of a marketplace:

* **Sales & Revenue** → the commercial process (what is sold, at what price, where).
* **Order Fulfillment** → the logistics process (can we promise and keep delivery dates?).
* **Payments** → the settlement process (are payments consistent with orders, which instruments dominate?).
* **Reviews / CSAT** → the post-purchase experience (quality proxy and early-warning signal).
* **Customers** → demand-side behaviour (marketplace growth depends on repeat purchase).
* **Sellers** → supply-side performance (marketplace health depends on seller accountability).

## 3.4 How They Translate into Analytical Requirements

The questions above impose hard technical requirements, each of which is traceable in the implementation:

| Requirement | Implied by | Implemented as |
|---|---|---|
| Revenue must be measured **per grain** (item vs order vs seller) to avoid double counting | Q1–Q6 vs Q7 | 4 facts with distinct grains; KPI rules state the source fact for every metric (Chapter 10) |
| Customer geography must reflect **where the customer was at purchase time** | Q16–Q17 | SCD2 `dim_customer` + point-in-time join in all three customer-touching facts |
| Reviews must never multiply item rows | Q13–Q15 | Reviews joined only at order grain; documented "forbidden join" |
| Payments must reconcile to orders without inflating sales | Q12 | Payment fact separate from item fact; order-grain `payment_total` |
| Unreached lifecycle milestones must not corrupt date analysis | Q8–Q9 | Role-playing date keys + `-2 Not Applicable` member |
| Seller accountability must distinguish seller lateness from carrier lateness | Q19 | `is_handover_late` on `fact_seller_order` |

# Chapter 4: Databricks Environment and Project Setup

## 4.1 Workspace Structure (actual, after the December 2026 restructure)

```text
/Users/ahmednabil332002@gmail.com/olist_ecommerce_analytics/
├── 00_setup/
│   └── 00_project_setup.ipynb          # UC infrastructure provisioning (idempotent)
├── 03_configuration/
│   ├── project_config.py               # Single Source of Truth (all names, paths, rules)
│   ├── pipeline_helpers.py             # Generic bronze/silver helpers (stream builder, quarantine)
│   ├── gold_helpers.py                 # Generic gold helpers (surrogate keys, date keys, lookups)
│   └── README.md
├── pipeline_medallion_architecture/    # the 12 SDP pipeline source files (+ gold/ later)
│   ├── bronze/bronze_ingestion.py      # 9 Auto Loader streaming tables (1 file)
│   ├── silver/silver_<entity>.py x9    # one file per silver table + its quarantine
│   ├── silver/silver_dq_pk_uniqueness.py
│   ├── silver/silver_dq_fk_integrity.py
│   ├── gold/  (13 files)               # 9 dim_*.py + 4 fact_*.py + README
│   └── README.md
├── 05_data_quality/                    # interactive, read-only profiling notebooks 1-3
├── 06_documentation/                   # architecture, data_dictionary, pipeline_documentation
├── 07_kpi_layer/
│   └── 01_kpi_catalog_validation.ipynb # 33 KPIs computed + persisted
├── 08_semantic_layer/
│   ├── 01_gold_column_comments.ipynb   # column comments on the 4 gold fact tables
│   └── 02_metric_views.ipynb           # 4 metric views DDL + benchmark reconciliation
├── 09_dashboards/                      # AI/BI dashboards (main: "Olist Analytics")
└── README.md
```

User-mandated organization rules (recorded in the project): **SDP sources stay `.py` files; interactive/doc work stays `.ipynb` notebooks; quarantine logic lives in the same file as its table; helpers contain only generic logic.** Old folder generations (`01_data_profiling`, `02_pipeline_medallion_architecture`, `04_documentation`, `01_bronze`, `02_silver`, `04_gold`) were moved to the workspace Trash during the restructure and are restorable.

## 4.2 Unity Catalog Configuration

| Object | Value | Created by |
|---|---|---|
| Catalog | `olist_ecommerce_catalog` | `00_setup/00_project_setup.ipynb` |
| Schemas | `landing` (volumes only), `bronze`, `silver`, `gold` | same |
| Later additions | `semantic` schema (metric views) | `08_semantic_layer/02_metric_views.ipynb` |
| Volume | `landing.raw_files` (managed UC Volume) | same setup notebook |

`00_project_setup.ipynb` is **idempotent** (`IF NOT EXISTS` everywhere) and also creates one folder per source table inside the volume, then verifies **9/9 files uploaded** before the pipeline may start ("The pipeline must NOT start until all nine files are in place").

## 4.3 Landing Volume and Raw File Organization

```text
/Volumes/olist_ecommerce_catalog/landing/raw_files/<source_folder>/<source_file>
```

One **dedicated folder per source table** (folder name == file stem). Consequences: every Auto Loader stream reads only its own folder, so no `fileNamePattern` filtering is needed, formats cannot interfere across streams, and schema evolution is isolated per source. A legacy single-folder volume (`landing/olist_files`) is retained but deprecated, pending drop.

## 4.4 Configuration Management (Single Source of Truth)

`03_configuration/project_config.py` defines, exactly once:

* Catalog/schema names and fully-qualified name builders (`bronze_table()`, `silver_table()`, `gold_table()`, `semantic_table()`).
* `SOURCES`: per-source folder, file name, format, reader options, description, expected rows.
* Reader option groups (`CSV_READER_OPTIONS`, `JSON_READER_OPTIONS`) and the type strategy (Parquet native / CSV+JSON all-string).
* Reference values: `TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"`, the 8 `ORDER_STATUSES`, 5 `PAYMENT_TYPES`, `ZIP_PATTERN = "^[0-9]{5}$"`, `COLUMN_RENAME_MAP` (misspelling fix), the IBGE `STATE_REGION`/`STATE_NAME` maps, `SCD_FAR_FUTURE = "2999-12-31 23:59:59"`, reserved keys `UNKNOWN_KEY=-1` / `NOT_APPLICABLE_KEY=-2`, `SELLER_RANKABLE_MIN_DELIVERED_ORDERS = 30`, the default analysis window (`2017-01-01` → `2018-09-01`).
* The **DQ rule catalog** (`DQ_RULES`: critical / warning / info per table), PK columns (`PK_COLUMNS`), FK relationships (`FK_RELATIONSHIPS`).
* Table registries: `SILVER_TABLES`, `DIM_TABLES`, `FACT_TABLES`, quarantine naming (`QUARANTINE_SUFFIX = "_quarantine"`).

Because every rule lives here, a DQ change is made once and drives expectations, quarantine logic and governance tables simultaneously.

**Import contract:** the folder name starts with a digit, so plain `import` cannot work. All modules import via `importlib.import_module("03_configuration.project_config")`. This works inside SDP because **SDP automatically places the pipeline root folder on `sys.path`**; interactive notebooks replicate it with the canonical bootstrap (`sys.path.insert(0, PROJECT_ROOT)`), hardcoded in exactly one place per notebook.

## 4.5 Python Modules and Reusable Helpers

| Module | Role | Notable contents |
|---|---|---|
| `pipeline_helpers.py` | Generic bronze/silver helpers — no dataset definitions | `_spark()` (lazy active session), column casters (`trim_str`, `to_timestamp`, `to_int`, `to_decimal`, `zip5`, `upper_state`, `lower_str`), `bronze_ingest()` (the single Auto Loader stream builder), `quarantine_violations()` (the single quarantine builder) |
| `gold_helpers.py` | Generic gold helpers — no dataset definitions | `sk()` (xxhash64 surrogate key), `date_key()` (YYYYMMDD), `far_future()`, `region()`/`state_name()` (config lookups), `month_name()`, `label()` |

Both modules deliberately avoid any `@dp` decorator — helpers only generic.

## 4.6 Execution Dependencies

```text
00_project_setup.ipynb  (UC infra, folders, 9/9 file verification)
        ↓
05_data_quality notebooks 01 → 02 → 03   (read-only profiling)
        ↓
SDP pipeline updates     (bronze → silver → gold, dependency-resolved)
        ↓
07_kpi_layer notebook    (33 KPIs → gold.kpi_catalog_results)
        ↓
08_semantic_layer notebooks  (column comments → metric views + reconciliation)
        ↓
09_dashboards            (AI/BI dashboard over metric views / gold)
```

## 4.7 Why Organized This Way

* **One table = one file** (silver and gold): each file owns its table's complete transformation, expectations and quarantine; no cross-file imports of decorated modules (which would duplicate dataset registration in SDP).
* **Code vs interaction separation:** pipeline sources are `.py` (SDP-supported only); notebooks are reserved for exploration, documentation and one-off DDL.
* **Config centralization:** paths, rules and reference data change in one file, and the DQ contract is enforced identically in expectations and quarantine logic.
* **Importable configuration despite digit-leading folder names:** `importlib` + SDP's `sys.path` root, eliminating hardcoded paths.

# Chapter 5: Architecture and Data Flow

## 5.1 Medallion Architecture Overview

| Layer | Purpose | Input | Output | Transformations | Tech |
|---|---|---|---|---|---|
| **Landing** | Raw files, untouched | 9 source files (parquet/json/csv) | UC Volume folders | None (folders only) | UC Volume |
| **Bronze** | Raw truth + lineage | Volume folders | 9 streaming tables | Add 5 metadata/lineage columns; keep ALL columns as delivered | Auto Loader (CloudFiles) streaming tables, SDP |
| **Silver** | Cleansed, typed, DQ-governed | Bronze batch reads | 9 materialized views + 9 quarantine companions + 2 DQ governance tables | Casting, standardization, dedup, dq_* flags, critical-rule quarantine | SDP materialized views with expectations |
| **Gold** | Dimensional model | Silver (+ Gold dims) | 4 facts + 9 dims (SDP materialized views in UC) | Surrogate keys, SCD2, aggregations, role-playing dates, PIT joins | SDP materialized views |
| **Analytics/BI** | Metrics & consumption | Gold | `kpi_catalog_results`, 4 metric views, AI/BI dashboard | KPI SQL, YAML metric definitions | Notebooks, UC metric views, AI/BI |

## 5.2 End-to-End Data Flow (Mermaid — reflecting the actual implementation)

```mermaid
flowchart TB
    subgraph Landing
        V[(UC Volume<br/>landing.raw_files<br/>9 dedicated folders)]
    end
    subgraph Bronze [Bronze - 9 streaming tables]
        B1[Auto Loader x9<br/>per-folder streams<br/>+ lineage columns<br/>+ _rescued_data]
    end
    subgraph Silver [Silver - SDP materialized views]
        S[9 cleansed tables<br/>typed / deduped / dq flags]
        Q[9 quarantine companions<br/>violated_rules + JSON]
        DQG[2 DQ governance tables<br/>PK uniqueness, FK integrity]
    end
    subgraph Gold [Gold - galaxy schema]
        F[4 facts<br/>fact_order_item / fact_order /<br/>fact_order_payment / fact_seller_order]
        D[9 dims incl. SCD2 dim_customer,<br/>dim_geography, dim_date, ...]
    end
    subgraph Analytics
        K[kpi_catalog_results<br/>33 KPIs]
        MV[4 metric views<br/>semantic.mv_sales,<br/>mv_order_fulfillment,<br/>mv_seller_performance, mv_payments]
        DS[AI/BI Dashboard<br/>Olist Analytics]
    end
    V --> B1 --> S
    S -- critical violations --> Q
    S -- informational checks --> DQG
    S --> D
    S --> F
    F --> K
    F --> MV
    D --> MV
    MV --> DS
    K -. benchmark reconciliation .-> MV
```

## 5.3 Layer Responsibilities and Storage

* **Bronze** stores *raw truth as delivered*: CSV/JSON columns remain STRING, Parquet keeps native types; misspelled source column names are preserved here and corrected only in Silver. Each table carries `_source_file_path`, `_source_file_name`, `_source_file_modified_at`, `_source_file_size_bytes`, `_ingested_at` (and `_rescued_data` when a rescue occurs).
* **Silver** owns all type casting, standardization, dedup and DQ enforcement. Lineage columns `_source_file_path` and `_ingested_at` are carried forward. No SCD2 and no grain changes happen here.
* **Gold** is the only layer allowed to change grain (aggregation into `fact_order`, `fact_seller_order`), to assign surrogate keys, and to model history (SCD2).
* Everything in Bronze/Silver/Gold is stored as **Unity Catalog tables backed by SDP materialized views / streaming tables** (Delta under the hood); the 4 gold fact tables are real Delta tables, while the 9 dims and `kpi_catalog_results` are SDP-backed UC **views** (verified — column `ALTER ... COMMENT` works only on the 4 fact tables and rejects views with `EXPECT_TABLE_NOT_VIEW`).

## 5.4 Pipeline Infrastructure

* One SDP pipeline: **"Olist Medallion Pipeline"** (`e1fa5e53-31b8-4584-a141-bc9f6c3d22ff`), serverless compute, **ADVANCED** edition (required for expectations), **triggered** mode (`continuous: false`; the dataset is static), **Photon enabled**. Tags: `project=olist_ecommerce_analytics`, `layer=bronze-silver`, `environment=development` (tags not updated after the gold phase).
* Root path = the project folder (on `sys.path`). Library configuration (current, verified from the pipeline spec): a single glob `pipeline_medallion_architecture/**`, which picks up all Bronze/Silver/Gold `.py` sources (earlier iterations listed an explicit set of 12 files). Shared modules in `03_configuration/` are outside the glob and are imported, not listed; READMEs and notebooks are ignored by SDP.
* Default publication schema `bronze`; silver/gold files publish via fully-qualified names into their schemas.
* SDP resolves inter-table dependencies automatically from the table references in code — no manual ordering.
* Latest updates (all `COMPLETED`): `f0219773` (bronze+silver, Dec 9 2026), `40bb119d` (bronze+silver, Dec 9 2026), `74a98cfb` (gold, Dec 10 2026).

---

# Chapter 6: Bronze Ingestion

## 6.1 Approach: Auto Loader inside SDP

All nine sources are ingested by **Auto Loader** (`format("cloudFiles")`) via **one stream per source table**, each reading only its own dedicated folder. The stream builder is generic and lives in `03_configuration/pipeline_helpers.py::bronze_ingest()`; the file `pipeline_medallion_architecture/bronze/bronze_ingestion.py` merely declares the nine tables as SDP **streaming tables** (`@dp.table`).

The core of the stream builder (from `pipeline_helpers.py`):

```python
reader = (
    _spark().readStream.format("cloudFiles")
    .option("cloudFiles.format", spec["format"])
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
)
# ... per-source reader_options ...
return (
    reader.load(f"{cfg.RAW_FILES_ROOT}/{spec['folder']}")
    .select(
        F.col("*"),
        F.col("_metadata.file_path").alias("_source_file_path"),
        F.col("_metadata.file_name").alias("_source_file_name"),
        F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
        F.col("_metadata.file_size").alias("_source_file_size_bytes"),
        F.current_timestamp().alias("_ingested_at"),
    )
)
```

(Reference: `pipeline_medallion_architecture/bronze/bronze_ingestion.py` + `03_configuration/pipeline_helpers.py`.)

## 6.2 Schema Inference, Evolution and Rescued Data

* **Schema inference** is enabled; checkpoints and schema tracking are **entirely SDP-managed** (the code never sets `cloudFiles.schemaLocation` or checkpoint locations — doing so in SDP is unsupported).
* **Schema evolution mode `addNewColumns`**: a new column in a future file pauses the stream once, gets added, and processing resumes; existing rows get NULL in the new column.
* **`_rescued_data`**: any column/type mismatch is rescued into this column instead of dropping data. This proved its worth during execution — CSV parse fragments from the reviews file surfaced there rather than being lost.

## 6.3 Type Strategy (Deliberate Design Decision)

| Source format | Bronze types | Rationale |
|---|---|---|
| Parquet (geolocation, order_items, orders) | Embedded native schema | The encoded schema is the authoritative reference |
| CSV / JSON (customers, payments, reviews, products, sellers, translation) | **ALL-STRING** ("raw truth") | Zip-code leading zeros survive; no type guessing at ingestion; **Silver owns all type casting** |

## 6.4 Metadata and Lineage Columns

Every Bronze table adds five ingestion-metadata columns for full traceability back to the exact source file: `_source_file_path`, `_source_file_name`, `_source_file_modified_at`, `_source_file_size_bytes`, `_ingested_at`. Silver carries `_source_file_path` and `_ingested_at` forward; Silver additionally exposes `violated_rules` / `quarantined_at` in quarantine companions.

## 6.5 Source-to-Bronze Mapping

| Raw file (folder) | Bronze streaming table | Format | Stream notes |
|---|---|---|---|
| `olist_geolocation_dataset/` | `bronze_geolocation` | Parquet | Native schema |
| `olist_order_items_dataset/` | `bronze_order_items` | Parquet | Native schema |
| `olist_orders_dataset/` | `bronze_orders` | Parquet | Native schema |
| `olist_products_dataset/` | `bronze_products` | JSON (multiLine) | Misspelled columns preserved as-is |
| `olist_sellers_dataset/` | `bronze_sellers` | JSON (multiLine) | |
| `product_category_name_translation/` | `bronze_category_translation` | JSON (multiLine) | |
| `olist_customers_dataset/` | `bronze_customers` | CSV | All-string; UTF-8; whitespace trimmed |
| `olist_order_payments_dataset/` | `bronze_order_payments` | CSV | All-string |
| `olist_order_reviews_dataset/` | `bronze_order_reviews` | CSV **multiLine** | Comment messages may contain embedded newlines |

## 6.6 Why Auto Loader

1. **Exactly-once per file** — pipeline restarts never duplicate rows (idempotent); no full reload required.
2. **Incremental by default** — new files are picked up without reprocessing history.
3. **Schema inference + evolution + rescued data** handle format drift natively.
4. **Folder isolation** per source replaces brittle `fileNamePattern` filtering.

## 6.7 First-Run Results (Bronze)

Bronze ingested all 9 tables on the first real pipeline run (Dec 9 2026; update `f0219773` then `40bb119d` after fixes): 1,000,163 geolocation rows, 112,650 items, 99,441 orders, 32,951 products, 3,095 sellers, 71 translation rows, 99,441 customer records, 103,886 payments, and **99,249** review rows (expected 99,224; the extra 25 rows are CSV parse fragments captured via rescued data — see Chapter 8).

# Chapter 7: Silver Transformation

## 7.1 Structural Pattern (identical in all 9 files)

Every silver file (`pipeline_medallion_architecture/silver/silver_<entity>.py`) contains:

1. A `transform(df)` function = the **complete** cleansing/standardization logic (defined exactly once per table).
2. `@dp.materialized_view` **main table** decorated with `@dp.expect_all_or_drop(DQ_RULES[table]["critical"])` and `@dp.expect_all(DQ_RULES[table]["warning"])`.
3. `@dp.materialized_view` **quarantine companion** that re-runs the *same* `transform()` and captures rejected rows via the shared `h.quarantine_violations()` helper.

This guarantees the quarantine sees rows with the **exact same cleansing logic** as the main table, without cross-file imports of decorated modules (which would duplicate dataset registration in SDP).

## 7.2 Shared Cleansing Policies (from `pipeline_helpers.py`)

| Policy | Implementation |
|---|---|
| Identifiers | Trimmed STRINGs |
| Zip prefixes | `lpad(trim(x), 5, "0")` — leading zeros preserved |
| Type casting | **Null-safe**: invalid values become NULL; critical DQ rules then reject them to quarantine — no row is lost silently |
| Monetary amounts | `DECIMAL(12,2)` |
| Timestamps | `to_timestamp(trim(x), "yyyy-MM-dd HH:mm:ss")` |
| Normalization | `lower_str` for status/payment type; `upper_state` for 2-letter state codes |
| Exact duplicates | Removed (`dropDuplicates()`), never more |
| Lineage | `_source_file_path`, `_ingested_at` preserved |
| SCD2 / grain changes | **Forbidden in Silver** — deferred to Gold |

## 7.3 Per-Table Transformations (Bronze → Silver)

| Table | Key standardization | Business logic / flags | Critical DQ (drop+quarantine) |
|---|---|---|---|
| `silver_orders` | status lower-cased; 4 lifecycle timestamps → TIMESTAMP | `dq_approved_at_missing`, `dq_delivered_carrier_missing`, `dq_delivered_customer_missing`, `dq_lifecycle_inconsistent` flags | order_id/customer_id not null; status ∈ 8 values; purchase timestamp not null |
| `silver_order_items` | price/freight → DECIMAL(12,2); item id → INT | Item grain preserved; shipping limit timestamped | order/item/product/seller ids not null; item_id ≥ 1; price, freight ≥ 0 |
| `silver_customers` | zip → 5-char lpad; state upper | Both identities stored; **no SCD2 here** | customer_id & customer_unique_id not null; zip `^[0-9]{5}$`; state `^[A-Z]{2}$` |
| `silver_products` | lengths → INT; **column renames** `product_name_lenght → product_name_length`, `product_description_lenght → product_description_length` | `dq_category_missing` flag for products without a category | product_id not null (category/weight/dimensions are warnings) |
| `silver_sellers` | zip lpad; state upper | | seller_id not null; zip/state regexes |
| `silver_category_translation` | trim both names | | both names not null |
| `silver_geolocation` | zip lpad; lat/lng → DOUBLE; state upper | **Only exact duplicates removed**; all distinct coordinates per prefix kept; centroid deferred to Gold | zip regex; lat ∈ [-90,90]; lng ∈ [-180,180]; state regex |
| `silver_order_payments` | sequential/installments → INT; value → DECIMAL(12,2); type lower | | order_id not null; sequential ≥ 1; type ∈ 5 values; value ≥ 0 (installments is a warning) |
| `silver_order_reviews` | score → INT; timestamps | Comment text trimmed only; newlines valid | review_id & order_id not null; score ∈ [1,5] |

## 7.4 Invalid Data Handling and Incremental Model

* **Warning-tier rows stay** in the table (monitored via expectations + `dq_*` flag columns).
* **Critical-tier rows are dropped** from the main table *and* captured in the quarantine companion with `silver_table`, `violated_rules`, `source_record_json`, `quarantined_at` — the Bronze raw row is never deleted.
* Silver tables are **SDP materialized views over batch reads of Bronze**: recompute is cheap, idempotent and deterministic; Silver reads Bronze tables (not files), so lineage flows through the pipeline graph. DQ governance tables (`silver_dq_pk_uniqueness`, `silver_dq_fk_integrity`) are also materialized views over the published silver tables.

## 7.5 Bronze/Silver Responsibility Separation

| Concern | Bronze | Silver |
|---|---|---|
| Column names (incl. misspellings) | as delivered | corrected (rename map) |
| Data types | as delivered (native or string) | analytical types |
| Duplicates | kept | exact duplicates removed |
| DQ enforcement | none | critical drop + quarantine; warning monitor |
| Lineage | 5 metadata columns | `_source_file_path`, `_ingested_at` |
| Business rules/flags | none | `dq_*` flags |
| Grain | source grain | source grain (unchanged) |

# Chapter 8: Data Quality Framework

## 8.1 Design: Three Severity Tiers

Defined once in `project_config.py::DQ_RULES` and enforced identically everywhere:

| Tier | Behavior | Where enforced |
|---|---|---|
| **Critical** | Row dropped from the silver table (`expect_all_or_drop`) **and** captured in the table's quarantine companion | Decorators + quarantine builder |
| **Warning** | Row stays in the table but is monitored (`expect_all`); many rules also produce a `dq_*` flag column | Decorators + transform |
| **Info** | Documentation/monitoring; checked via dedicated DQ governance tables | `silver_dq_pk_uniqueness`, `silver_dq_fk_integrity` |

## 8.2 Check Types Implemented

| Check type | Implementation | Tables covered |
|---|---|---|
| **PK uniqueness (informational)** | `silver_dq_pk_uniqueness` — groups by declared composite PK, lists duplicated key values with counts; empty result = all PKs unique. `silver_geolocation` excluded (no natural key); reviews keyed by `(review_id, order_id)` | 8 tables with declared PKs |
| **FK / referential integrity (informational)** | `silver_dq_fk_integrity` — left-anti join per declared relationship, counts orphan child rows; known findings (missing category translations) are **expected** here and monitored, not failures | 7 declared relationships (orders→customers, items→orders/products/sellers, payments→orders, reviews→orders, products→translation) |
| **Null checks** | Critical: keys and required fields (`IS NOT NULL`); Warning: city presence, timestamps | all tables |
| **Domain / range checks** | Status ∈ 8 values; payment type ∈ 5 values; review score ∈ [1,5]; lat/lng ranges; zip/state regexes | orders, payments, reviews, geolocation, customers, sellers |
| **Type validity** | Null-safe casts; invalid → NULL → critical rules reject | all tables |
| **Business rules** | Price/freight ≥ 0; item_id, sequential ≥ 1; lifecycle consistency (`delivered ⇒ customer date present`); weight/dimension positivity (warning) | items, orders, products |
| **Duplicates** | Exact duplicates removed in every table; declared-PK duplicates monitored by the PK uniqueness check | all tables |
| **Quarantine** | Per-table companion; row-level `violated_rules` + full record JSON | 9 tables |

## 8.3 Failure Handling and Monitoring

* A row failing a critical rule **never disappears**: main table (dropped) + quarantine companion (captured with reasons) + Bronze (raw preserved). Nothing is lost silently.
* Monitoring surfaces: SDP pipeline event log / expectation metrics, quarantine row counts, and the two governance tables.
* A dedicated maintenance runbook exists in `06_documentation/pipeline_documentation` ("How to Run" + "Maintenance").

## 8.4 Executed DQ Results (verified)

| Result | Value |
|---|---|
| Quarantined rows (order reviews) | 26 (25 raw CSV parse fragments + related) — raw ingest 99,249 → silver 99,223 |
| Geolocation | 1,000,163 raw → 738,332 silver (261,831 exact duplicates removed; ~840k rows rescued from quarantine after the `[0-9]` regex fix) |
| PK uniqueness check | **0 duplicates** across all declared keys (13/13 grain-uniqueness validations PASS at Gold) |
| FK integrity check | **0 orphans** on all 7 relationships **except** the known finding: 13 product categories without translation (products affected: 610 / 1.85%) |
| Orders | 160 orders missing `order_approved_at` (0.16%) — warning tier, flagged not rejected |
| Gold grain validation | grain uniqueness 13/13 PASS, FK integrity 14/14 PASS (KPI/semantic validation phases) |

## 8.5 Implemented vs Proposed

**Implemented and verified:** three-tier expectations, per-table quarantine companions, PK uniqueness & FK integrity governance tables, DQ profiling notebooks. **Proposed only (not implemented):** pipeline-level alerting/notifications, automatic quarantine reprocessing flows, statistical/Anomaly-detection monitors (see Chapter 17).

---

# Chapter 9: Dimensional Modeling (Gold Layer)

## 9.1 Model Style: Galaxy (Constellation) Schema — and Why

The Gold layer is a **Kimball galaxy schema**: **4 fact tables + 9 conformed dimensions**, implemented as SDP materialized views in `olist_ecommerce_catalog.gold`.

Why not a single star schema? Because the business questions of Chapter 3 live at **four genuinely different grains**:

| Fact | Grain | Analytical home |
|---|---|---|
| `fact_order_item` | one unit of one product sold by one seller in one order (order_id + order_item_id) | product / category / seller-level sales & freight |
| `fact_order` | one row per order (99,441 incl. 775 itemless orders) | order lifecycle / fulfillment / order-grain finance |
| `fact_order_payment` | one row per payment instrument (order_id + payment_sequential) | payment reconciliation & instrument mix |
| `fact_seller_order` | one row per distinct (order, seller) pair (100,010) | seller revenue & seller fulfillment accountability |

A single mega-fact would force one grain and make at least three domains either wrong or inefficient; the galaxy keeps each question at its natural grain while sharing conformed dimensions (date, geography, customer, seller, product, category, status).

## 9.2 Surrogate Keys and Reserved Members

* Surrogate keys are **deterministic BIGINTs**: `xxhash64` over the `"|"`-joined natural key parts (`gold_helpers.sk()`); NULL parts coalesce to empty strings. The same natural key always yields the same key — stable across full rebuilds.
* Date keys are **YYYYMMDD integers** (`gold_helpers.date_key()`), matching `dim_date.date_key`.
* Two **reserved members** exist in every dimension: **`-1` = Unknown** (value exists in business terms but is missing in the data) and **`-2` = Not Applicable** (the attribute does not apply — e.g. an unreached lifecycle milestone). They can never collide with generated keys because `xxhash64` returns non-negative values; only the exact keys `-1`/`-2` are reserved.

## 9.3 The 9 Dimensions

| Dimension | Rows (verified) | Key design | Purpose |
|---|---|---|---|
| `dim_date` | 1,316 | date_key (YYYYMMDD int) | role-playing date dimension (fiscal attrs: year, quarter, month, weekofyear, locale-independent month names) |
| `dim_geography` | 19,178 | geography_key = xxhash64(zip prefix) | zip-prefix geography with standardized city/state/region |
| `dim_customer` | 96,352 rows (96,096 people) | **customer_key = version key; customer_durable_key = person key** | SCD Type 2 on address; cohorts, Type-1 person attributes |
| `dim_product` | 32,951 | product_key | products with category key, weight/size bands |
| `dim_category` | 72 | category_key | categories (Portuguese + English labels) |
| `dim_seller` | 3,095 | seller_key | sellers with geography key, region, volume tier |
| `dim_order_status` | 8 | order_status_key | the 8 lifecycle statuses with flag attributes (is_delivered, is_canceled_or_unavailable) |
| `dim_payment_type` | 5 | payment_type_key | credit_card, boleto, voucher, debit_card, not_defined |
| `dim_review` | 99,224 | review_key = xxhash64(review_id, order_id) | review scores/comments (order-level grain) |

## 9.4 SCD Type 2 Customer Dimension (detailed)

`gold/dim_customer.py` implements a full **SCD Type 2 on address** (zip prefix + state):

* A new version starts when **zip prefix OR state** changes between a person's consecutive orders (ordered by purchase timestamp, then `order_id` as a deterministic tie-break). **City spelling variations alone never** trigger a version; the stored city is the version's first-order city.
* `valid_from_ts` = first-order timestamp of the version; `valid_to_ts` (exclusive) = next version's `valid_from_ts`; the current version stays open until the far-future sentinel **`2999-12-31 23:59:59`**.
* Exactly one `is_current` version per person; validity ranges are contiguous and non-overlapping; `A → B → A` produces three versions.
* **Two keys:** `customer_key` identifies an address *version* (never count people with it); `customer_durable_key` identifies the *person* (use for unique-customer counts, cohorts, repeat analysis).
* Type 1 person-level attributes (snapshot at build): first purchase date/cohort/state, lifetime orders, purchase occasions, `customer_type` (repeat/single).
* **Why version customer geography at all:** facts must attribute each order to the address the customer had *at purchase time* — otherwise regional analysis silently rewrites history. All three customer-touching facts do a **point-in-time (PIT) range join** `valid_from_ts <= purchase_ts < valid_to_ts`, with unmatched orders falling back to the `-1 Unknown` member.
* Documented edge case: two orders of the same person at the exact same second with a zip/state change between them resolve to the newer version (does not break uniqueness of the match).
* Future incremental loads are described in the code (MERGE close-and-insert); the **current build is a deterministic full recompute** — the MERGE path is proposed, not yet implemented.

## 9.5 The 4 Fact Tables

| Fact | Measures (selection) | FKs | Distinctive features |
|---|---|---|---|
| `fact_order_item` (112,650) | `item_price`, `item_freight_value`, `item_total_value` (price+freight), `item_quantity` (1/row), `is_same_state` | product_key, category_key, seller_key, customer_key (PIT), geography keys, status_key, purchase/shipping-limit date keys | transaction fact; **the** home for product/category/seller sales; customer key = address version valid at purchase time |
| `fact_order` (99,441) | order item/seller/product counts, `order_price`, `order_freight`, `order_value`, avg/max item price, `payment_total`, `payment_count`, installments max, voucher flag, `review_score`, **fulfillment durations** (`approval_hours`, `carrier_handover_hours`, `transit_hours`, `total_delivery_days`, `estimated_delivery_days`, `delivery_delay_days`) and flags (`is_delivered_on_time`, `is_delivered_early`, `is_multi_item`, `is_multi_seller`, `has_no_items`) | customer keys (PIT), status key, **7 role-playing date keys** (purchase, approved, shipping-limit, carrier, delivered, estimated, review-created), review_key | **accumulating snapshot**; unreached milestones = `-2`; latest review per order via deterministic `max(struct(creation_date, review_id, review_score))`; **never sum `order_price` across orders for product revenue** |
| `fact_order_payment` (103,886) | `payment_value`, installments, sequential | order, customer (PIT), payment_type_key, purchase date key | payment instrument grain; 99,440 paid orders; 3 known `not_defined` (R$0) rows |
| `fact_seller_order` (100,010) | `seller_order_item_count`, `seller_order_product_count`, `seller_order_price`, `seller_order_freight`, `seller_order_total`, `seller_order_share`, `is_only_seller`, `is_multi_item_pair`, **`is_handover_late`** | seller_key, seller/customer geography keys, customer keys (PIT), status key, purchase date key, review_key | **bridge fact** between the sales constellation and seller performance; `is_handover_late` = seller's last shipping limit passed **before** actual carrier handover (undelivered orders use `current_timestamp` as reference) — separates seller accountability from carrier accountability |

## 9.6 Role-Playing Dates and Multiple Date Relationships

`dim_date` is joined to `fact_order` **seven times** (purchase / approved / shipping-limit / carrier / delivered / estimated / review-created) and once (purchase) to each other fact. Unreached milestones use the `-2 Not Applicable` key, so time-series analysis by any milestone never invents dates. `dim_date` rows: 1,316.

## 9.7 Gold ER Diagram (actual model)

```mermaid
erDiagram
    fact_order_item ||--|| dim_product : product_key
    fact_order_item ||--|| dim_category : category_key
    fact_order_item ||--|| dim_seller : seller_key
    fact_order_item ||--|| dim_customer : customer_key_PIT
    fact_order_item ||--|| dim_date : purchase_date_key
    fact_order_item ||--|| dim_order_status : order_status_key
    fact_order_item ||--|| dim_geography : customer_geography_key
    fact_order_item ||--|| dim_geography : seller_geography_key

    fact_order ||--|| dim_customer : customer_key_PIT
    fact_order ||--|| dim_date : purchase_date_key
    fact_order ||--|| dim_date : approved_date_key
    fact_order ||--|| dim_date : carrier_date_key
    fact_order ||--|| dim_date : delivered_date_key
    fact_order ||--|| dim_date : estimated_delivery_date_key
    fact_order ||--|| dim_order_status : order_status_key
    fact_order ||--o| dim_review : review_key

    fact_order_payment ||--|| dim_payment_type : payment_type
    fact_order_payment ||--|| dim_date : purchase_date_key
    fact_order_payment ||--|| dim_customer : customer_key_PIT

    fact_seller_order ||--|| dim_seller : seller_key
    fact_seller_order ||--|| dim_customer : customer_key_PIT
    fact_seller_order ||--|| dim_date : purchase_date_key
    fact_seller_order ||--o| dim_review : review_key

    dim_product ||--|| dim_category : category_key
    dim_seller ||--|| dim_geography : seller_geography_key
    dim_customer ||--|| dim_geography : customer_geography_key
```

(`fact_order_payment` carries `order_id` as a degenerate identifier linking it to the order-grain `fact_order` for order-level finance.)

# Chapter 10: KPI Design

## 10.1 Grain Discipline (double-counting avoidance)

Every KPI declares its **source fact and grain**; the calculation rules are stored in `gold.kpi_catalog_results` alongside the values. The core rules:

* **Product sales** = `SUM(item_price)` on `fact_order_item` (item grain) — **excludes freight**.
* **Freight** = `SUM(item_freight_value)` on `fact_order_item` — kept separate from sales because it is a logistics cost line, not product revenue, and it is naturally analyzed by different groupings (carrier/route, distance proxies) than sales (category/product).
* **Payments** = `SUM(payment_value)` on the payment grain, aggregated per order only via `fact_order.payment_total`. Payments live on their **own** fact because one order can have multiple instruments; mixing payment rows into the item fact would double-count both.
* **Order-grain finance** (`fact_order.order_price`, `order_freight`, `order_value`) is for order/fulfillment views only — the fact's own comment states: *"NEVER sum order_price across orders for product revenue"*.
* **Seller revenue** = `SUM(seller_order_price)` on `fact_seller_order` — never mixed with `fact_order_item` (different grain).
* **Customer counts** always use `customer_durable_key` (never the version key).

## 10.2 The 33-KPI Catalog (actual computed values)

All values below are the persisted results in `olist_ecommerce_catalog.gold.kpi_catalog_results` (computed Dec 10 2026).

| Domain | KPI | Value | Calculation (rule) |
|---|---|---|---|
| Sales & Revenue | total_sales_revenue | **R$13,591,643.70** | SUM(item_price) on fact_order_item |
| Sales & Revenue | total_freight_revenue | **R$2,251,909.54** | SUM(item_freight_value) on fact_order_item |
| Sales & Revenue | total_gmv | R$15,843,553.24 | SUM(item_total_value) = price + freight |
| Sales & Revenue | total_payment_value | R$16,008,872.12 | SUM(payment_total) on fact_order (all payment rows) |
| Sales & Revenue | avg_order_value | R$160.99 | AVG(payment_total) per order with payments |
| Sales & Revenue | avg_item_price | R$120.65 | AVG(item_price) per line |
| Sales & Revenue | freight_to_sales_ratio | 0.1657 | freight / sales |
| Sales & Revenue | items_sold | 112,650 | COUNT(*) on fact_order_item |
| Sales & Revenue | distinct_products_sold | 16,503 | COUNT(DISTINCT product_key > 0) |
| Order Fulfillment | total_orders | 99,441 | COUNT(*) on fact_order |
| Order Fulfillment | delivered_rate | 0.9762 | delivered / total (via dim_order_status) |
| Order Fulfillment | canceled_or_unavailable_rate | 0.0063 | canceled+unavailable / total |
| Order Fulfillment | on_time_delivery_rate | **0.9188** | AVG(is_delivered_on_time) among delivered |
| Order Fulfillment | avg_delivery_days | 12.56 | AVG(total_delivery_days), delivered |
| Order Fulfillment | avg_estimated_delivery_days | 23.74 | AVG(estimated_delivery_days), delivered |
| Order Fulfillment | avg_delivery_delay_days | −11.18 | AVG(delivery_delay_days); negative = early |
| Order Fulfillment | avg_approval_hours | 10.42 | approved_at − purchase_timestamp |
| Payments | avg_payment_installments | 2.93 | AVG(payment_installments), primary rows |
| Payments | voucher_usage_rate | 0.0389 | orders with voucher / paid orders |
| Payments | credit_card_value_share | 0.7834 | credit_card value / total payment value |
| Payments | boleto_value_share | 0.1792 | boleto value / total |
| Payments | avg_payments_per_order | 1.04 | AVG(payment_count) per paid order |
| Reviews / CSAT | avg_review_score | 4.09 | AVG(review_score), real reviews (key > 0) |
| Reviews / CSAT | review_coverage_rate | 0.4978 | orders with review / total orders |
| Reviews / CSAT | negative_review_rate | 0.1454 | reviews ≤ 2 / all reviews |
| Reviews / CSAT | review_with_message_rate | 0.4114 | reviews with non-empty message / all |
| Customers | unique_customers | 96,096 | COUNT(DISTINCT customer_durable_key) on fact_order |
| Customers | repeat_customer_rate | **0.0312** | customers with >1 order / all customers (2,997/96,096) |
| Customers | avg_orders_per_customer | 1.0348 | AVG(orders per durable key) |
| Sellers | active_sellers | 3,095 | COUNT(DISTINCT seller_id) on fact_seller_order |
| Sellers | avg_revenue_per_seller | R$4,391.48 | total_sales_revenue / active_sellers |
| Sellers | avg_items_per_seller_order | 1.1264 | AVG(seller_order_item_count) |
| Sellers | multi_seller_order_rate | 0.0130 | orders with >1 seller / orders with items |

## 10.3 Benchmark Validation

9 KPIs carry hard benchmarks from the Phase-0 baselines; **all 9 PASS** (tolerance 0.01): sales/freight/GMV/payment totals, items_sold, total_orders, on_time_delivery_rate (0.9188), unique_customers, repeat_customer_rate.

## 10.4 Implementation Notes

* KPI results are computed in `07_kpi_layer/01_kpi_catalog_validation.ipynb` and **persisted** via `saveAsTable` to `gold.kpi_catalog_results` (domain, kpi, value, calc_rule, benchmark, status, computed_at).
* Implementation lesson embedded in the code: `AVG(BOOLEAN)` fails in Spark SQL — boolean rate measures are cast to `DOUBLE`/`INT` before averaging.
* `repeat_customer_rate` was cross-validated three ways (KPI notebook, metric-view dataset, dashboard counter) and **supersedes** the earlier raw-profiling figure of 3.36% (which counted raw order-level rows rather than the validated model).
* An insight worth highlighting: **on-time rate equals early rate** (0.9188) because zero orders were delivered exactly on the estimated date (delay = 0 count is 0 on `fact_order`).

---

# Chapter 11: Databricks Metric Views (Semantic Layer)

## 11.1 What Metric Views Are and Why This Project Uses Them

Unity Catalog **metric views** (SQL `WITH METRICS LANGUAGE YAML`) define reusable business metrics — dimensions, measures, joins, formats and synonyms — once, centrally, so that any consumer (dashboards, SQL, Genie-style agents) uses the **same governed definitions** instead of re-implementing SQL per analysis. For this project they are the **semantic layer** between the Gold constellation and the dashboard: business-friendly names (e.g. `sales_revenue`, `category_label`), BRL currency and percent formats, and synonyms for natural-language discovery.

## 11.2 Deployed Metric Views (actual definitions)

Deployed into schema `olist_ecommerce_catalog.semantic` by `08_semantic_layer/02_metric_views.ipynb`:

| Metric view | Source fact | Grain (rows) | Joins declared |
|---|---|---|---|
| `mv_sales` | `gold.fact_order_item` | order item (112,650) | 6: product, category, seller, customer (PIT version), customer_geo, order_date — all `many_to_one` with `rely: at_most_one_match: true` |
| `mv_order_fulfillment` | `gold.fact_order` | order (99,441) | 3: order status, purchase date, customer |
| `mv_seller_performance` | `gold.fact_seller_order` | order × seller (100,010) | 4: seller, order status, purchase date, customer |
| `mv_payments` | `gold.fact_order_payment` | payment row (103,886) | 3: payment type, purchase date, customer (PIT) |

## 11.3 Real Definition Excerpt — `mv_sales`

```yaml
version: 1.1
source: olist_ecommerce_catalog.gold.fact_order_item
joins:
  - name: product
    source: olist_ecommerce_catalog.gold.dim_product
    on: source.product_key = product.product_key
    cardinality: many_to_one
    rely:
      at_most_one_match: true
  # ... category, seller, customer (on source.customer_key = customer.customer_key),
  # ... customer_geo, order_date — identical pattern
dimensions:
  - name: purchase_date
    expr: order_date.date
    format: {type: date, date_format: year_month_day}
  - name: category_label
    expr: category.category_label
    synonyms: [product category, product line]
  - name: customer_state
    expr: customer.customer_state
    synonyms: [buyer state, customer province]
  - name: customer_type
    expr: customer.customer_type
measures:
  - name: sales_revenue
    expr: SUM(source.item_price)
    comment: Sum of line-item prices in BRL. Excludes freight.
    format: {type: currency, currency_code: BRL, abbreviation: compact}
    synonyms: [revenue, sales, gmv]
  - name: freight_revenue
    expr: SUM(source.item_freight_value)
    synonyms: [freight, shipping cost]
  - name: order_count
    expr: COUNT(DISTINCT source.order_id)
  - name: customer_count
    expr: COUNT(DISTINCT customer.customer_durable_key)   # durable key dedupes SCD2 versions
  - name: avg_item_price
    expr: SUM(source.item_price) / COUNT(1)
```

(Reference: `08_semantic_layer/02_metric_views.ipynb`, cell "DDL — mv_sales"; the other three views follow the same pattern with their own dimensions/measures.)

## 11.4 Design Rules Applied

* **Cardinality honesty:** every join is `many_to_one` with `rely.at_most_one_match: true` — safe because Phase-3 validation proved grain uniqueness (13/13) and FK integrity (14/14 with 0 orphans on the used paths).
* **Formats:** all monetary measures are `currency`/BRL; date dimensions use explicit `date_format` (a format of type `date` **requires** `date_format` — a DDL gotcha hit and fixed during authoring).
* **Synonyms** on key dimensions/measures (category, customer state, revenue) prepare the layer for natural-language analytics.
* **`try_divide` hotfix (2026-12-11):** rate measures in `mv_order_fulfillment` and `mv_seller_performance` use `try_divide` so groups with no delivered orders return NULL instead of raising DIVIDE_BY_ZERO.

## 11.5 Validation Against Benchmarks (all PASS, 2026-12-11)

| Metric view | Measure | Expected | Actual | Status |
|---|---|---|---|---|
| mv_sales | sales_revenue | 13,591,643.70 | 13,591,643.70 | PASS |
| mv_sales | freight_revenue | 2,251,909.54 | 2,251,909.54 | PASS |
| mv_sales | item_count | 112,650 | 112,650 | PASS |
| mv_sales | order_count (orders with items) | 98,666 | 98,666 | PASS |
| mv_sales | seller_count | 3,095 | 3,095 | PASS |
| mv_order_fulfillment | order_count | 99,441 | 99,441 | PASS |
| mv_order_fulfillment | canceled_order_count (canceled + unavailable) | 1,234 | 1,234 | PASS |
| mv_order_fulfillment | on_time_delivery_rate | 0.9188 | 0.91885 | PASS |
| mv_seller_performance | seller_order_pair_count | 100,010 | 100,010 | PASS |
| mv_seller_performance | seller_revenue | 13,591,643.70 | 13,591,643.70 | PASS |
| mv_seller_performance | seller_freight | 2,251,909.54 | 2,251,909.54 | PASS |
| mv_payments | payment_value_total | 16,008,872.12 | 16,008,872.12 | PASS |
| mv_payments | payment_count | 103,886 | 103,886 | PASS |
| mv_payments | paid_order_count | 99,440 | 99,440 | PASS |

Additional dimension-slice checks (monthly sales trend, payment-type breakdown, seller volume tiers) all executed successfully via `MEASURE()` + `GROUP BY ALL`; grouping `mv_payments` by payment type surfaces the 3 known `not_defined` payments (R$0).

## 11.6 Supporting Metadata Work

`08_semantic_layer/01_gold_column_comments.ipynb` documents the 4 gold **fact** tables at column level. A verified platform constraint shapes this: `ALTER COLUMN ... COMMENT` works **only on the 4 gold fact tables** (real Delta tables); the 9 dims and `kpi_catalog_results` are SDP-backed UC **views** and reject the statement (`EXPECT_TABLE_NOT_VIEW`). Dimension documentation therefore lives in table comments + metric-view YAML instead.

# Chapter 12: Analytics, Dashboards and Genie

## 12.1 The Dashboard

The project's analytics delivery layer is the AI/BI dashboard **"Olist Analytics"** (`09_dashboards/Olist Analytics.lvdash.json`):

* **6 pages** mirroring the 6 KPI domains: *Executive Overview, Sales & Revenue, Customer Analytics, Product & Seller, Delivery & Logistics, Customer Experience*.
* **25 counter tiles + 25 charts/tables**, **30 filters** (a global date-range default of 2017-01-01 → 2018-08-31, customer region/state, seller state, order status, etc.), **14 datasets**.
* Layout: a text header per page, a filter band, a KPI band (exec page: 5 cards of width 2; other pages: 4 cards of width 3), and 2×2 chart grid rows (width 6, height 7).
* Data sources: the four **metric views** (`semantic.mv_*`) and the Gold facts for counter-level measures that need precomputed one-row datasets (e.g. `customer_repeat_rate` 3.12%, review rate measures — ratio expressions in counters are unreliable, so dedicated pre-aggregated datasets with `disaggregatedData: true` are used).
* **Status: implemented and render-validated (screenshots checked across every page), but NOT published** — publication was deliberately not performed (not requested).
* The dashboard folder also contains two other dashboards built in earlier phases: *Olist Executive Overview* and *Olist Delivery & Logistics* (they coexist; "Olist Analytics" is the consolidated one).

Page → content mapping (what each page shows):

| Page | Counters (examples) | Charts (examples) |
|---|---|---|
| Executive Overview | current sales, orders, AOV, on-time rate, repeat rate | sales & orders trend, delivery trend, KPI bridge/summary tables |
| Sales & Revenue | total sales, freight, orders, AOV | monthly sales, sales by category, by region, payment mix |
| Customer Analytics | unique customers, repeat customers, repeat rate, avg orders | order-value buckets, cohort map, retention, repeat sales |
| Product & Seller | product sales, seller revenue, active sellers, seller AOV | top products, top sellers, seller tiers, handover analysis |
| Delivery & Logistics | delivered, avg days, on-time, early | monthly delivery, delay distribution, state delivery, days trend |
| Customer Experience | avg review, low-score share, coverage, negative rate | score distribution, review by state, review vs delay, review trend |

## 12.2 Genie Integration

**No Genie space is implemented.** The semantic layer is prepared for conversational analytics (business-friendly naming, synonyms like "buyer state" / "revenue / sales / gmv"), but no Genie agent/space exists in the project today — this is stated explicitly to avoid overstating delivered functionality.

# Chapter 13: Performance and Optimization

## 13.1 Implemented and Verified

| Technique | Where | Effect |
|---|---|---|
| **Auto Loader incremental ingestion** | Bronze | exactly-once per file; restarts never duplicate rows; no full reload |
| **SDP-managed checkpoints & schema tracking** | Bronze streams | no manual checkpoint management; schema evolution without code changes |
| **Materialized views** (Silver + Gold) | SDP | pre-computed, dependency-ordered tables; dashboard queries never read raw files |
| **Photon** | pipeline compute (`photon: true`) | vectorized execution for pipeline updates |
| **Serverless compute** | pipeline + dashboard | no cluster management; fast startup |
| **Streaming tables for Bronze** | SDP | streaming ingestion semantics with batch-queryable results |
| **Medallion layering** | architecture | raw truth isolated; expensive cleansing & modeling done once, not per query |
| **Deterministic surrogate keys (xxhash64)** | Gold | stable keys across rebuilds — no re-keying cascades |

## 13.2 Configured / Platform-Managed

* Unity Catalog governance on every object (catalog/schema/volume); column comments on the 4 fact tables for self-documenting consumption.
* Delta table features under the hood are managed by SDP/UC defaults; the project does not hand-tune them (see below for what is explicitly proposed instead).

## 13.3 Considered but NOT Implemented (labeled clearly)

* **Row tracking + deletion vectors on Bronze tables** — proposed to enable row-level change tracking and efficient updates.
* **MERGE-based incremental Gold loads** (close-and-insert SCD2) — described in `dim_customer.py`'s documentation; current Gold is a deterministic full recompute.
* **Liquid clustering** on facts/dims — not configured.
* **Scheduled/continuous pipeline trigger** — pipeline is triggered mode; a Lakeflow Job schedule is documented as the intended productionization step (not yet created).

---

# Chapter 14: Pipeline Execution and Validation Results

## 14.1 Pipeline Configuration (as run)

| Setting | Value |
|---|---|
| Name | Olist Medallion Pipeline |
| ID | `e1fa5e53-31b8-4584-a141-bc9f6c3d22ff` |
| Compute | Serverless, Photon enabled |
| Edition | ADVANCED (expectations) |
| Mode | Triggered (`continuous: false`, `development: false`) |
| Catalog / default schema | `olist_ecommerce_catalog` / `bronze` |
| Libraries | glob `pipeline_medallion_architecture/**` |
| Root | the project folder (on `sys.path`) |

## 14.2 Execution History (verified from the pipeline API)

| Update | Date | Outcome |
|---|---|---|
| `f0219773` | 2026-12-09 | **COMPLETED** — first real bronze+silver run (after a validate-only run `358342` passed) |
| `40bb119d` | 2026-12-09 | **COMPLETED** — bronze+silver re-run after the zip regex fix |
| `74a98cfb` | 2026-12-10 | **COMPLETED** — normal (incremental) update materializing the 13 gold datasets |
| dry runs `75097ee8`, `821f1777` | earlier | validation-only passes |

So: every layer result reported in this document comes from **real, completed pipeline updates** — not merely dry runs. (Gold was additionally preceded by a validate-only run.)

## 14.3 Dependency Graph as Resolved by SDP

```text
Auto Loader (9 streams) → bronze_* (9 streaming tables)
bronze_* → silver_* (9 MVs, batch reads) → silver_*_quarantine (same file, same transform)
silver_* → silver_dq_pk_uniqueness, silver_dq_fk_integrity
silver_* → gold dims (9) → gold facts (4; facts also read dims like dim_order_status/dim_customer)
```

Dependencies are resolved automatically from table references — no manual ordering.

## 14.4 Refresh Semantics

* Bronze streams are **incremental and exactly-once per file**; a full refresh is not needed and is explicitly discouraged in the runbook ("Do NOT trigger a full refresh unless necessary — checkpoints live inside the pipeline state").
* Silver/Gold are **materialized views recomputed deterministically** from their sources; recompute is idempotent and keys are stable (xxhash64), so a rebuild does not shift surrogate keys.

## 14.5 Validation Results (cumulative, all verified)

**Row counts per layer** (Bronze = config expectations achieved; Silver/Gold = materialized):

| Object | Rows | Object | Rows |
|---|---|---|---|
| bronze_geolocation | 1,000,163 | dim_date | 1,316 |
| bronze_order_items | 112,650 | dim_category | 72 |
| bronze_orders | 99,441 | dim_order_status | 8 |
| bronze_products | 32,951 | dim_payment_type | 5 |
| bronze_sellers | 3,095 | dim_geography | 19,178 |
| bronze_category_translation | 71 | dim_product | 32,951 |
| bronze_customers | 99,441 | dim_seller | 3,095 |
| bronze_order_payments | 103,886 | dim_review | 99,224 |
| bronze_order_reviews | **99,249** (+25 parse fragments) | dim_customer | 96,352 (96,096 people) |
| silver_order_reviews | 99,223 (26 quarantined) | fact_order_item | 112,650 |
| silver_geolocation | 738,332 (261,831 dupes removed) | fact_order | 99,441 |
| (other silver tables) | = bronze minus critical rejects | fact_order_payment | 103,886 |
| | | fact_seller_order | 100,010 |

**DQ validation:** grain uniqueness **13/13 PASS**; FK integrity **14/14 PASS** (0 orphans beyond the known 13 untranslated categories); PK uniqueness check empty; SCD2 invariants clean (exactly one current version per person; contiguous ranges); PIT join matched **112,650/112,650** order items.

**Financial reconciliation:** product sales R$13,591,643.70 / freight R$2,251,909.54 / payments R$16,008,872.12 — consistent across KPI catalog, metric views and dashboard datasets.

**Semantic layer validation:** 14/14 benchmark checks PASS (table in Chapter 11.5).

**KPI validation:** 33 KPIs computed and persisted; 9/9 hard benchmarks PASS.

## 14.6 Known Issues (explicit, never fabricated)

1. **25 CSV parse fragments** in the reviews source produce 25 extra raw rows; 26 review rows were quarantined overall (silver 99,223 vs raw 99,249).
2. **160 orders (0.16%)** missing `order_approved_at` — warning tier, flagged via `dq_approved_at_missing`.
3. **610 products (1.85%)** missing a category; **13 categories** lack English translation — monitored by the FK integrity table, surfaced in Gold as `Unknown` members rather than dropped.
4. **775 orders have no items** — retained in `fact_order` (`has_no_items`) with item measures zero/coalesced; they are excluded from item-grain analyses by design (order_count on `mv_sales` = 98,666).
5. **3 `not_defined` payments (R$0)** — kept and surfaced (not silently removed).
6. **Dimension tables are SDP-backed views** — column-level comments cannot be set on them (platform constraint `EXPECT_TABLE_NOT_VIEW`), documented rather than worked around.
7. **Dashboard is unpublished** (deliberate; no publication was requested).
8. The pipeline **tags** still say `layer=bronze-silver` (not updated after the gold phase) — cosmetic metadata lag, documented here for accuracy.

# Chapter 15: Challenges and Technical Decisions

Each entry: problem → investigation → solution → rationale → impact.

## 15.1 Regex Escaping in SDP Runtime (`\d` failure)

* **Problem:** the zip-code critical rule `RLIKE '^\d{5}$'` quarantined ~840k valid geolocation rows in the first run — inside SQL string literals, `\d` does not survive escaping in the SDP runtime.
* **Investigation:** quarantine `violated_rules` showed the zip rule firing on perfectly valid 5-digit prefixes.
* **Solution:** replaced the pattern with an explicit character class: `'^[0-9]{5}$'` (now codified in `project_config.ZIP_PATTERN` with a comment explaining the lesson).
* **Impact:** rescued ~840k rows; became a documented rule: *use `[0-9]` classes, never `\d`, in Spark RLIKE strings*.

## 15.2 CSV Parse Fragments in Reviews

* **Problem:** `bronze_order_reviews` ingested 99,249 rows vs 99,224 expected.
* **Investigation:** the extra rows were multiLine-CSV parse fragments, visible via `_rescued_data`.
* **Solution:** kept raw truth in Bronze; critical DQ quarantined 26 rows; silver = 99,223.
* **Rationale:** Bronze must reflect what actually arrived; DQ decides what reaches Silver.

## 15.3 Two Customer Identities

* **Problem:** `customer_id` (one per order) masquerades as a customer key; naive analysis inflates customers by ~3.4%.
* **Solution:** `dim_customer` keyed on `customer_unique_id` with SCD2 address versions; durable vs version keys; KPIs count people via `customer_durable_key`.
* **Impact:** correct 96,096 unique customers and a defensible 3.12% repeat rate (reconciled three ways; superseding the raw 3.36% figure).

## 15.4 Geolocation Fan-Out

* **Problem:** 1M+ rows, 261,831 exact duplicates, up to 1,146 coordinates per zip prefix — any "pick one coordinate" choice is arbitrary.
* **Solution:** Silver removes only exact duplicates and keeps all distinct coordinates; geography standardization deferred to Gold (`dim_geography` per zip prefix).
* **Rationale:** no silent information loss in Silver; decisions live in the modeling layer.

## 15.5 Reviews Must Not Join to Items

* **Problem:** reviews are order-level; joining through items adds phantom rows (demonstrated: +29 rows in profiling).
* **Solution:** composite PK `(review_id, order_id)` (review_id alone has 814 duplicates); reviews attached only to order-grain facts, latest review chosen deterministically (`max(struct(...))`).

## 15.6 Misspelled Source Columns

* **Problem:** `product_name_lenght` / `product_description_lenght`.
* **Solution:** Bronze preserves as delivered; Silver renames via `COLUMN_RENAME_MAP` (documented in the data dictionary).
* **Rationale:** raw fidelity vs analytical usability separation.

## 15.7 Grains Cannot Be Merged — Galaxy Schema

* **Problem:** one fact cannot serve sales, fulfillment, payments and seller analyses without double counting.
* **Solution:** 4 facts at 4 grains + strict KPI grain rules (Chapter 10.1) + metric views that pin one grain each.
* **Alternatives rejected:** a single mega-fact (double counting payments/sellers); additive-only aggregated facts (lose drill-down).

## 15.8 SDP Runtime Import Semantics (`spark` Injection)

* **Problem:** SDP injects `spark` only into **decorated** modules; a bare `spark` in imported helpers raises `NameError` at runtime.
* **Solution:** `pipeline_helpers._spark()` returns `SparkSession.getActiveSession()` lazily (works in SDP and notebooks alike).
* **Impact:** helpers stay import-safe everywhere; recorded as a core runtime lesson.

## 15.9 Gold DDL/Code Gotchas

* Unparenthesized `expr > 0` followed by a newline bound `.alias()` to the int → `'int' object has no attribute 'alias'` in `dim_review.py`; fixed by wrapping comparisons in parentheses.
* `iso_week()` is not an available SQL function; `dim_date` uses `F.weekofyear(col)`.
* xxhash64 keys are signed; only exact `-1`/`-2` are reserved members (documented invariant).
* Metric-view DDL specifics: the SQL runner splits on `;`, so semicolons inside YAML comments break the `$$` heredoc (PARSE_SYNTAX_ERROR); `format.type: date` requires `date_format`; `rely` accepts only `at_most_one_match`.
* `AVG(BOOLEAN)` fails; rate KPIs cast booleans to DOUBLE/INT.

## 15.10 Views vs Tables in Gold

* **Problem:** column comments were wanted on all 13 gold datasets; SDP-backed views reject `ALTER COLUMN COMMENT` (`EXPECT_TABLE_NOT_VIEW`).
* **Solution:** comments applied to the 4 fact tables (real Delta tables); dimension documentation lives in table comments + metric-view YAML.
* **Rationale:** work with the platform contract, document the boundary.

## 15.11 Configuration Import in a Digit-Leading Folder

* **Problem:** `03_configuration` cannot be a normal Python package (`import 03_configuration...` is invalid syntax).
* **Solution:** `importlib.import_module("03_configuration.project_config")`, relying on SDP putting the root on `sys.path` and the canonical notebook bootstrap elsewhere.

# Chapter 16: Final Results and Business Value

## 16.1 What Was Built (final architecture)

A complete, validated medallion lakehouse on Databricks:

* **1** Unity Catalog catalog, **5** schemas (landing, bronze, silver, gold, semantic), **1** raw-file volume with 9 isolated source folders.
* **1** Lakeflow Spark Declarative Pipeline (serverless, ADVANCED) ingesting **9** sources via Auto Loader and materializing **9 bronze streaming tables**, **20 silver datasets** (9 cleansed + 9 quarantine + 2 DQ governance) and **13 gold datasets** (9 dims + 4 facts).
* **33** KPIs persisted with benchmarks (`gold.kpi_catalog_results`, 9/9 hard benchmarks PASS).
* **4** Unity Catalog metric views (validated 14/14 against benchmarks).
* **1** AI/BI dashboard ("Olist Analytics": 6 pages, 25 counters, 25 charts, 30 filters) — implemented, render-validated, unpublished.
* **3** profiling notebooks, **3** documentation notebooks, **2** semantic-layer notebooks, **1** setup notebook, plus project READMEs and a centralized config module.

## 16.2 Final Table Counts per Layer

| Layer | Objects | Total rows |
|---|---|---|
| Bronze | 9 streaming tables | ~1.64M rows (incl. 99,249 review raw rows) |
| Silver | 9 cleansed + 9 quarantine + 2 governance | 738,332 (geolocation) + ~1.7M across the rest (item/orders/products/etc. ≈ source volumes) |
| Gold | 9 dims + 4 facts | 4 facts (415,987 rows) + 9 dims (≈352k rows) |
| Semantic | 4 metric views | views over 415,987 fact rows |

## 16.3 Analytical Capabilities Delivered (demonstrated)

| Capability | Evidence |
|---|---|
| Revenue visibility (sales, freight, GMV, payments) | reconciled totals across KPI catalog + metric views + dashboard |
| Order monitoring (status mix, lifecycle durations) | `fact_order` accumulating snapshot; 8 status attributes |
| Delivery performance analysis | on-time 91.88%, avg 12.56 days, delay distribution, per state/month |
| Customer behaviour | 96,096 unique customers, 3.12% repeat rate, cohorts, order-value buckets |
| Seller evaluation | 3,095 sellers, revenue per seller, volume tiers, handover accountability (`is_handover_late`) |
| Payment reconciliation | 103,886 payments across 99,440 orders; instrument mix (78.3% credit card, 17.9% boleto) |
| Review analysis | 4.09 avg score, 49.8% coverage, 14.5% negative rate; review vs delivery-delay relationship |

## 16.4 Business Questions Supported (demonstrated vs potential)

* **Demonstrated** (implemented KPIs + dashboard pages): the 20 questions of Chapter 3, each answerable today with governed, validated numbers.
* **Potential** (foundation exists, not built): ad-hoc conversational analytics via a Genie space over the metric views; cross-marketplace comparisons (no other data in scope); forecasting (no time-series model in scope).

## 16.5 Technical Skills Demonstrated

Unity Catalog & volumes design; Auto Loader streaming ingestion; Lakeflow Spark Declarative Pipelines (streaming tables, materialized views, expectations, quarantine patterns, serverless/Photon); PySpark window functions (SCD2 reconstruction, deterministic review selection); Kimball dimensional modeling (galaxy schema, SCD2, role-playing dates, accumulating snapshots, degenerate dimensions, reserved members); data quality engineering (three-tier expectations, quarantine governance, PK/FK validation); Databricks metric views (semantic layer, YAML DDL, benchmark reconciliation); KPI engineering and reconciliation; AI/BI dashboard design.

## 16.6 Why This Has Business Value

* **Trust:** every number a decision-maker sees is validated against benchmarks and grain-checked; nothing is a one-off spreadsheet query.
* **Speed:** business questions map directly to metric-view measures and dashboard tiles — no bespoke SQL required.
* **Safety:** bad data is quarantined and visible, not silently dropped or silently wrong.
* **Evolution:** new sources are one config entry + one bronze table + one silver file away; KPIs and metric views extend declaratively.

---

# Chapter 17: Future Improvements (Proposed — Not Implemented)

Everything in this chapter is a **proposal**. None of it exists in the project today.

## 17.1 Pipeline & Ingestion

* **Scheduled production trigger:** wrap the pipeline in a Lakeflow Job with a daily/weekly cron task (and permissions via service principal if others must run it). Currently triggered mode only, run manually.
* **Deletion-vector / row-tracking on Bronze:** enable Delta deletion vectors + row tracking on bronze tables to support row-level corrections without full reloads.
* **Dedicated external-location landing** (cloud storage instead of a managed volume) when data lands from upstream systems, with file-arrival triggers.
* **Quarantine reprocessing flow:** a reviewed-and-replay pattern that corrects quarantined rows and re-injects them into Silver (today quarantine is a monitored graveyard, by design).

## 17.2 Modeling & Quality

* **MERGE-based incremental Gold loads** (SCD2 close-and-insert) as documented in `dim_customer.py`, replacing deterministic full recompute when volumes grow.
* **Liquid clustering** on large dims/facts (`dim_geography`, `dim_review`, `fact_order_item`) chosen per query pattern.
* **Anomaly detection monitors** (Databricks Lakehouse Monitoring) on freshness, volume and KPI drift, replacing purely expectation-based checks.
* **GE Great Expectations / dbt tests parity layer** if the pipeline is ever ported outside SDP.

## 17.3 Semantic & Analytics

* **Genie space** over the four metric views for conversational analytics (the synonyms and business naming are already in place for this).
* **Publish the dashboard** and add alert-based subscribers on key KPIs (on-time rate, negative-review rate).
* **Forecasting tiles** (AI_FORECAST on monthly revenue/delivery KPIs).
* **Row-level security / ABAC policies** on customer geography if the data is shared beyond the current single-user setup.

## 17.4 Operating Model

* Move config + pipeline sources into a **Declarative Automation Bundle** (Git-backed) with dev/prod targets.
* Add **CI validation** (pipeline dry-run on PR) and **unit tests** for transforms.
* Retire the **legacy volume** `landing/olist_files` after confirming no consumers.
* Update pipeline **tags** (`layer=bronze-silver` → include gold) and refresh the outdated "not yet executed" note in `06_documentation/pipeline_documentation`.

---

# Presentation Preparation Reference

This section condenses the document into material for the future presentation. It is a reference, not slides.

## P.1 The Project Story (narrative arc)

1. **The raw material:** the Olist Brazilian e-commerce dataset — 9 files, ~1.6M rows, real-world mess: misspelled columns, duplicate review IDs, a geolocation table with 1M rows and 261k duplicates, orders with missing timestamps, reviews that must never be joined to line items.
2. **The decision:** build a governed lakehouse, not a pile of notebooks — medallion architecture, Kimball galaxy schema, quality gates at every layer.
3. **The build:** Unity Catalog → Auto Loader bronze → expectation-governed silver with quarantine → 13-dataset gold constellation → 33 validated KPIs → 4 metric views → 1 dashboard.
4. **The proof:** every layer validated — row counts match expectations, 13/13 grain checks, 14/14 FK checks, 9/9 KPI benchmarks, 14/14 semantic-layer reconciliations.
5. **The outcome:** 20 business questions answerable with governed numbers today, plus a semantic layer ready for conversational analytics.

## P.2 Technical Highlights (the "wow" facts)

* **One declarative pipeline** ingests 9 heterogeneous formats (parquet/CSV/JSON) with schema evolution and rescued data — zero rows lost, raw truth preserved in Bronze.
* **Three-tier data quality**: critical rules drop + quarantine with full JSON evidence; warning rules flag (`dq_*` columns); info checks feed two governance tables. Every rejected row is visible with its reason.
* **Real SCD Type 2** on customer address reconstructed from event history (not maintained upstream), with **two keys** (version vs person) and **point-in-time joins** in three facts — so regional analysis reflects where customers *were*.
* **Galaxy schema with 4 facts at 4 grains** and strict KPI grain rules: sales R$13.59M (items), freight R$2.25M (items), GMV R$15.84M, payments R$16.01M — never mixed.
* **Role-playing dates ×7** on the order accumulating snapshot, with `-2 Not Applicable` for unreached milestones.
* **Metric views** as a governed semantic layer: 14/14 reconciliation vs benchmarks, `try_divide` hardening, business synonyms ready for Genie.

## P.3 Key Numbers to Memorize

| Number | Meaning |
|---|---|
| 9 sources / 3 formats | ingestion breadth |
| 1,000,163 → 738,332 | geolocation raw → silver (261,831 dupes removed) |
| 99,249 → 99,223 | reviews raw → silver (26 quarantined) |
| 99,441 orders / 112,650 items / 103,886 payments / 100,010 seller-pairs | fact grains |
| 96,096 customers, 3.12% repeat | customer base (durable-key counted) |
| 3,095 sellers | supply side |
| R$13,591,643.70 / R$2,251,909.54 / R$15,843,553.24 / R$16,008,872.12 | sales / freight / GMV / payments |
| 91.88% on-time, 12.56 avg days, −11.18 avg delay (early) | delivery performance |
| 4.09 avg review, 49.8% coverage, 14.5% negative | CSAT |
| 33 KPIs, 9/9 benchmarks PASS | KPI layer |
| 14/14 metric-view checks PASS | semantic layer |
| 13/13 grain + 14/14 FK PASS | model validation |

## P.4 Architectural Decisions Worth Defending (with one-line rationales)

| Decision | One-line rationale |
|---|---|
| Medallion (bronze/silver/gold) | raw truth, governed quality, and analysis-ready modeling each get their own contract |
| Auto Loader + SDP | exactly-once incremental ingestion with zero manual checkpoint code |
| All-string CSV/JSON in Bronze | no ingestion-time type guessing; leading zeros and truth preserved; Silver owns casting |
| Expectations + quarantine in the same file | rejected rows are captured with reasons; cleansing logic can never diverge between main and quarantine |
| Galaxy schema, 4 facts | one grain per business process; double counting made structurally impossible |
| SCD2 customer + PIT joins | geography analysis reflects purchase-time reality, not current state |
| Deterministic xxhash64 keys | rebuilds never re-key the warehouse |
| Metric views as semantic layer | one governed definition per metric, reused by every consumer |
| Full-recompute silver/gold | dataset-sized; correctness and simplicity over premature incremental complexity |

## P.5 Challenges → Solutions (talking points)

* `\d` regex escaping broke the zip rule → ~840k rows rescued by `[0-9]` classes; lesson codified in config.
* 25 CSV parse fragments appeared as extra raw rows → rescued-data column + critical DQ quarantine kept everything visible.
* Two customer identities (order-level vs person) → SCD2 dimension with durable key; repeat rate corrected from 3.36% (raw) to 3.12% (validated).
* SDP injects `spark` only into decorated modules → lazy `SparkSession.getActiveSession()` helper pattern.
* Views reject column comments → documented fact-table-only comments; dimension docs via table comments + metric-view YAML.
* Metric-view DDL gotchas (semicolon in YAML comment, `date_format` requirement, `rely` semantics) → captured as authoring rules.

## P.6 Suggested Presentation Storyline (10 sections)

1. **Hook:** "1.6M rows of real Brazilian e-commerce data — and every number in our final dashboard is validated."
2. **The problem:** messy data + no single source of truth → wrong business answers.
3. **The architecture** (end-to-end Mermaid from Chapter 5): files → volume → bronze → silver → gold → semantic → dashboard.
4. **Ingestion deep-dive:** Auto Loader, schema evolution, rescued data (show the geolocation story).
5. **Quality framework:** three tiers + quarantine with real quarantined-row example.
6. **Dimensional model:** galaxy schema, SCD2 customer, role-playing dates (show ER diagram).
7. **KPI discipline:** grain rules + 9/9 benchmarks.
8. **Semantic layer + dashboard:** metric views, reconciliation, dashboard tour.
9. **Challenges & lessons:** the five talking points of P.5.
10. **Results & what's next:** business capabilities delivered; future improvements (Genie, incremental gold, scheduling).

## P.7 Anticipated Q&A

* *Why not one big fact table?* → Chapter 15.7 (grain conflict = double counting).
* *Why full recompute instead of incremental?* → dataset-sized, deterministic, idempotent; MERGE path documented as the growth path (Ch 9.4, 17.2).
* *Is the dashboard live?* → implemented and render-validated, deliberately unpublished (Ch 12.1).
* *Is Genie integrated?* → not implemented; the semantic layer is prepared for it (Ch 12.2, 17.3).
* *How do you know the numbers are right?* → benchmarks at KPI, metric-view and model level (Ch 14.5).

---

## Document Control

| Field | Value |
|---|---|
| Document | OLIST_PROJECT_COMPLETE_DOCUMENTATION.md |
| Project | Olist E-commerce Analytics |
| Generated | 2026-12-16 |
| Source of truth | actual project implementation (config, pipeline sources, notebooks, pipeline API state) |
| Verification status | all counts/metrics cross-checked against executed results; unverified or outdated items flagged inline |

*End of documentation.*