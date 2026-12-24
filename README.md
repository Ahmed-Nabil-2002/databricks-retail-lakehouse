# Olist E-commerce Analytics - Lakehouse Medallion Project

A complete Data Engineering project on the **Olist Brazilian E-commerce**
dataset using the Medallion Architecture (Landing -> Bronze -> Silver -> Gold)
on Databricks: Unity Catalog + Volumes + Auto Loader + Spark Declarative
Pipelines (SDP) + Delta.

## Status (December 2026)

| Component | Status |
|---|---|
| Unity Catalog: `olist_ecommerce_catalog` (4 schemas + landing volumes) | Created & verified |
| Raw-files storage: per-table folders in `raw_files` volume | Created - awaiting file upload |
| Bronze ingestion (Auto Loader, 9 streaming tables) | Code ready - not yet run |
| Silver layer (9 tables + 9 quarantine + 2 DQ governance, one file per table) | Code ready - not yet run |
| SDP pipeline `Olist Medallion Pipeline` | Configured - not yet run |
| Gold layer | RESERVED - out of scope by design |

> The nine source files have NOT been uploaded yet. The first pipeline update
> must happen only after each file is placed in its dedicated folder under
> `raw_files/` (Auto Loader needs at least one file per source to infer the schema).

## Project Structure

```text
olist_ecommerce_analytics/
│
├── README.md                        # This file
│
├── 00_setup/                        # Interactive notebooks
│   └── 00_project_setup.ipynb      # Idempotent UC + volume + folder setup
│
├── pipeline_medallion_architecture/ # SDP pipeline sources (.py only)
│   ├── bronze/
│   │   └── bronze_ingestion.py      # 9 streaming tables (Auto Loader)
│   ├── silver/                      # One Silver table = one source file
│   │   ├── silver_orders.py         #   Each file also defines its own
│   │   ├── silver_order_items.py    #   quarantine companion table
│   │   ├── silver_customers.py
│   │   ├── silver_products.py
│   │   ├── silver_sellers.py
│   │   ├── silver_category_translation.py
│   │   ├── silver_geolocation.py
│   │   ├── silver_order_payments.py
│   │   ├── silver_order_reviews.py
│   │   ├── silver_dq_pk_uniqueness.py # DQ governance checks
│   │   └── silver_dq_fk_integrity.py
│   └── gold/                        # RESERVED - no implementation yet
│       └── README.md
│
├── 03_configuration/                # Shared modules (SDP-importable)
│   ├── project_config.py            # Single Source of Truth
│   ├── pipeline_helpers.py          # Generic reusable helpers
│   └── README.md
│
├── 05_data_quality/                 # Interactive notebooks
│   ├── 01_dataset_overview.ipynb
│   ├── 02_data_profiling.ipynb
│   └── 03_data_quality_assessment.ipynb
│
├── 06_documentation/                # Documentation notebooks
│   ├── architecture.ipynb
│   ├── data_dictionary.ipynb
│   └── pipeline_documentation.ipynb
│
└── Olist Medallion Pipeline.dbpipeline.json   # SDP pipeline object
```

**File-format strategy (critical):** everything executed by the SDP pipeline
(`pipeline_medallion_architecture/bronze/`, `pipeline_medallion_architecture/silver/`,
`03_configuration/`) stays in valid `.py`
modules; everything exploratory, analytical, or documentary lives in native
Databricks notebooks (`.ipynb`). No `.py` file was renamed - notebooks were
built as proper notebook structures with cells and metadata.

## Quickstart

1. **Upload the nine source files** - each into its own folder:
   `/Volumes/olist_ecommerce_catalog/landing/raw_files/<source_table>/`
   (exact folder names are listed in `03_configuration/project_config.py`)
2. Run the `05_data_quality` notebooks in order (1 -> 2 -> 3) to validate
   the data before the first pipeline update.
3. Start the `Olist Medallion Pipeline` - the first update builds the 9
   bronze streaming tables, then the 9 silver tables, their 9 quarantine
   companions, and the 2 DQ governance tables.
4. Review the expectation metrics and the quarantine tables after the run.

## Raw Data Layout (raw_files volume)

| Folder | File | Bronze table |
|---|---|---|
| olist_geolocation_dataset | olist_geolocation_dataset.parquet | bronze_geolocation |
| olist_order_items_dataset | olist_order_items_dataset.parquet | bronze_order_items |
| olist_orders_dataset | olist_orders_dataset.parquet | bronze_orders |
| olist_products_dataset | olist_products_dataset.json | bronze_products |
| olist_sellers_dataset | olist_sellers_dataset.json | bronze_sellers |
| product_category_name_translation | product_category_name_translation.json | bronze_category_translation |
| olist_customers_dataset | olist_customers_dataset.csv | bronze_customers |
| olist_order_payments_dataset | olist_order_payments_dataset.csv | bronze_order_payments |
| olist_order_reviews_dataset | olist_order_reviews_dataset.csv | bronze_order_reviews |

## Silver Layer Design

* **One Silver table = one Python source file** (mandatory architecture rule).
  Each `silver_<entity>.py` contains the complete transformation logic for its
  table, its SDP materialized view, its expectations, and its quarantine
  companion. Generic reusable logic lives in `03_configuration/pipeline_helpers.py`.
* **Quarantine per table** (`silver_<entity>_quarantine`): rows rejected by
  critical rules are captured with the violated rule names and the full record
  as JSON - defined in the same file as the table it serves, so both use the
  exact same cleansing logic. Bronze always keeps the raw row as well.
* **Three-tier DQ**: critical (drop + quarantine), warning (monitored),
  informational (PK uniqueness and FK integrity tables).

## Git Folder Note

The project is currently a regular workspace folder. To convert it into a Git
folder, create an empty GitHub repository and provide its URL - the GitHub
OAuth credential is already connected for this account.
