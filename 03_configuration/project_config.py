# -*- coding: utf-8 -*-
"""
===============================================================================
project_config.py | Centralized project configuration (Single Source of Truth)
Olist E-commerce Analytics - Medallion Lakehouse on Databricks
===============================================================================
All Unity Catalog object names, volume paths, raw-file locations, naming
conventions, reference values, and data-quality rules are defined exactly ONCE
in this module. Every pipeline source file, shared helper module, and notebook
imports its settings from here; no path or business rule is duplicated anywhere
else in the project.

Import contract (works in BOTH the SDP pipeline runtime and notebooks):

    import importlib
    cfg = importlib.import_module("03_configuration.project_config")

Spark Declarative Pipelines automatically add the pipeline root folder (the
`olist_ecommerce_analytics` folder) to sys.path, so this module is importable
inside the pipeline runtime with no hardcoded absolute paths. Interactive
notebooks must add the project root to sys.path first (see the canonical
bootstrap in 00_setup/00_project_setup.ipynb).

NOTE: the "03_configuration" folder name starts with a digit, so it cannot be
imported with a regular `import` statement; always use importlib.import_module().
===============================================================================
"""

# ------------------------------------------------------------------------------
# 1) Unity Catalog infrastructure
# ------------------------------------------------------------------------------
CATALOG = "olist_ecommerce_catalog"

SCHEMAS = {
    "landing": "landing",   # Raw-file volumes only; no tables live here
    "bronze": "bronze",     # Raw data as delivered + ingestion metadata
    "silver": "silver",     # Cleansed/standardized tables + DQ governance tables
    "gold": "gold",         # RESERVED - not yet implemented (awaiting model approval)
}


def bronze_table(name: str) -> str:
    """Return the fully qualified name of a bronze table."""
    return f"{CATALOG}.bronze.{name}"


def silver_table(name: str) -> str:
    """Return the fully qualified name of a silver table."""
    return f"{CATALOG}.silver.{name}"


def gold_table(name: str) -> str:
    """Return the fully qualified name of a gold table (reserved for future use)."""
    return f"{CATALOG}.gold.{name}"


# ------------------------------------------------------------------------------
# 2) Raw data storage (Landing schema volumes)
# ------------------------------------------------------------------------------
# Each of the nine source files lives in its own dedicated folder inside the
# raw_files volume. Every Auto Loader stream reads ONLY from its own folder,
# which isolates file formats and prevents any cross-file interference.
RAW_VOLUME = "raw_files"
RAW_FILES_ROOT = f"/Volumes/{CATALOG}/landing/{RAW_VOLUME}"


def source_folder(bronze_name: str) -> str:
    """Return the volume path of the dedicated raw-file folder for a bronze source."""
    return f"{RAW_FILES_ROOT}/{SOURCES[bronze_name]['folder']}"


# Legacy volume from the previous single-folder layout (source/). Deprecated:
# kept only until the new per-table folder structure is verified, after which
# it can be dropped.
LEGACY_LANDING_VOLUME = "/Volumes/olist_ecommerce_catalog/landing/olist_files"


# ------------------------------------------------------------------------------
# 3) Source files - one dedicated folder per source table
# ------------------------------------------------------------------------------
# Type strategy (deliberate design decision, validated against the data):
#   * Parquet sources keep their embedded native schema.
#   * CSV and JSON sources are read as ALL-STRING ("raw truth"): no type
#     guessing at ingestion, zip-code leading zeros survive intact, and the
#     Silver layer owns all type casting.
CSV_READER_OPTIONS = {
    "header": "true",
    "sep": ",",
    "encoding": "UTF-8",
    "multiLine": "false",
    "ignoreLeadingWhiteSpace": "true",
    "ignoreTrailingWhiteSpace": "true",
}

# JSON files may be pretty-printed, so multiLine is required to read them
# correctly.
JSON_READER_OPTIONS = {"multiLine": "true"}

SOURCES = {
    "bronze_geolocation": {
        "folder": "olist_geolocation_dataset",
        "file_name": "olist_geolocation_dataset.parquet",
        "format": "parquet",
        "reader_options": {},
        "description": (
            "Geographic coordinates (lat/lng) per zip-code prefix, plus city "
            "and state. Zip-prefix level coordinates."
        ),
        "expected_rows": 1_000_163,
    },
    "bronze_order_items": {
        "folder": "olist_order_items_dataset",
        "file_name": "olist_order_items_dataset.parquet",
        "format": "parquet",
        "reader_options": {},
        "description": (
            "Order line items - item-level grain: one row per order line item."
        ),
        "expected_rows": 112_650,
    },
    "bronze_orders": {
        "folder": "olist_orders_dataset",
        "file_name": "olist_orders_dataset.parquet",
        "format": "parquet",
        "reader_options": {},
        "description": (
            "Orders and their full lifecycle timestamps and status."
        ),
        "expected_rows": 99_441,
    },
    "bronze_products": {
        "folder": "olist_products_dataset",
        "file_name": "olist_products_dataset.json",
        "format": "json",
        "reader_options": dict(JSON_READER_OPTIONS),
        "description": (
            "Products with attributes; source contains misspelled column "
            "names (documented in COLUMN_RENAME_MAP)."
        ),
        "expected_rows": 32_951,
    },
    "bronze_sellers": {
        "folder": "olist_sellers_dataset",
        "file_name": "olist_sellers_dataset.json",
        "format": "json",
        "reader_options": dict(JSON_READER_OPTIONS),
        "description": "Sellers with their geographic attributes.",
        "expected_rows": 3_095,
    },
    "bronze_category_translation": {
        "folder": "product_category_name_translation",
        "file_name": "product_category_name_translation.json",
        "format": "json",
        "reader_options": dict(JSON_READER_OPTIONS),
        "description": "Portuguese -> English product category name translation.",
        "expected_rows": 71,
    },
    "bronze_customers": {
        "folder": "olist_customers_dataset",
        "file_name": "olist_customers_dataset.csv",
        "format": "csv",
        "reader_options": dict(CSV_READER_OPTIONS),
        "description": (
            "Order-level customer records: customer_id is unique per order, "
            "while customer_unique_id is the true customer identity."
        ),
        "expected_rows": 99_441,
    },
    "bronze_order_payments": {
        "folder": "olist_order_payments_dataset",
        "file_name": "olist_order_payments_dataset.csv",
        "format": "csv",
        "reader_options": dict(CSV_READER_OPTIONS),
        "description": (
            "Payments - one order may have multiple payment instruments."
        ),
        "expected_rows": 103_886,
    },
    "bronze_order_reviews": {
        "folder": "olist_order_reviews_dataset",
        "file_name": "olist_order_reviews_dataset.csv",
        "format": "csv",
        "reader_options": dict(CSV_READER_OPTIONS, multiLine="true"),
        "description": (
            "Order-level reviews (not item level); comment messages may "
            "contain embedded newlines, hence multiLine CSV."
        ),
        "expected_rows": 99_224,
    },
}


# ------------------------------------------------------------------------------
# 4) Reference values
# ------------------------------------------------------------------------------
# Timestamp format used across the raw data: e.g. 2018-04-11 13:27:45
TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"

ORDER_STATUSES = [
    "created", "approved", "invoiced", "processing",
    "shipped", "delivered", "canceled", "unavailable",
]

PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]

# Brazilian zip-code prefix: exactly 5 digits, kept as STRING so that
# leading zeros are never lost.
ZIP_PATTERN = "^[0-9]{5}$"  # for use inside RLIKE ([0-9] class: \d does not survive SQL string escaping)


# ------------------------------------------------------------------------------
# 5) Column-name standardization
# ------------------------------------------------------------------------------
# The source contains known misspellings ("lenght" instead of "length").
# They are corrected in the Silver layer only; Bronze keeps the original
# column names as delivered. The mapping is documented in the data dictionary.
COLUMN_RENAME_MAP = {
    "product_name_lenght": "product_name_length",
    "product_description_lenght": "product_description_length",
}


# ------------------------------------------------------------------------------
# 6) Silver tables and DQ governance naming
# ------------------------------------------------------------------------------
# Architectural principle: ONE Silver table = ONE Python source file.
# Each pipeline_medallion_architecture/silver/silver_<entity>.py file defines
# the cleansed table AND its per-table quarantine companion (rows rejected by
# critical rules).
SILVER_TABLES = [
    "silver_orders",
    "silver_order_items",
    "silver_customers",
    "silver_products",
    "silver_sellers",
    "silver_category_translation",
    "silver_geolocation",
    "silver_order_payments",
    "silver_order_reviews",
]

QUARANTINE_SUFFIX = "_quarantine"


def quarantine_table(silver_name: str) -> str:
    """Return the fully qualified name of the quarantine companion of a silver table."""
    return silver_table(f"{silver_name}{QUARANTINE_SUFFIX}")


# Informational DQ governance tables (defined in their own source files).
PK_UNIQUENESS_TABLE = "silver_dq_pk_uniqueness"
FK_INTEGRITY_TABLE = "silver_dq_fk_integrity"


# ------------------------------------------------------------------------------
# 7) Data Quality rules (Silver layer)
# ------------------------------------------------------------------------------
# Rule severity tiers:
#   critical -> rows are dropped from the silver table (expect_all_or_drop)
#               AND captured in the table's quarantine companion.
#   warning  -> rows stay in the silver table but are monitored (expect_all);
#               many also carry a dq_* flag column inside the table.
#   info     -> documentation and monitoring notes, checked via the dedicated
#               DQ governance tables in silver_dq_pk_uniqueness.py and
#               silver_dq_fk_integrity.py.
DQ_RULES = {
    "silver_orders": {
        "critical": {
            "valid_order_id": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
            "valid_customer_id": "customer_id IS NOT NULL AND length(trim(customer_id)) > 0",
            "valid_order_status": "order_status IN ('created','approved','invoiced','processing','shipped','delivered','canceled','unavailable')",
            "valid_purchase_timestamp": "order_purchase_timestamp IS NOT NULL",
        },
        "warning": {
            "lifecycle_consistent": "order_status <> 'delivered' OR order_delivered_customer_date IS NOT NULL",
            "approved_at_present": "order_approved_at IS NOT NULL",
            "estimated_delivery_present": "order_estimated_delivery_date IS NOT NULL",
        },
        "info": ["Missing delivery timestamps are expected for certain order statuses; tracked via dq_* flags."],
    },
    "silver_order_items": {
        "critical": {
            "valid_order_id": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
            "valid_order_item_id": "order_item_id IS NOT NULL AND order_item_id >= 1",
            "valid_product_id": "product_id IS NOT NULL AND length(trim(product_id)) > 0",
            "valid_seller_id": "seller_id IS NOT NULL AND length(trim(seller_id)) > 0",
            "valid_price": "price IS NOT NULL AND price >= 0",
            "valid_freight_value": "freight_value IS NOT NULL AND freight_value >= 0",
        },
        "warning": {
            "shipping_limit_present": "shipping_limit_date IS NOT NULL",
        },
        "info": ["Item-level grain: no aggregation of items into orders at the Silver layer."],
    },
    "silver_customers": {
        "critical": {
            "valid_customer_id": "customer_id IS NOT NULL AND length(trim(customer_id)) > 0",
            "valid_customer_unique_id": "customer_unique_id IS NOT NULL AND length(trim(customer_unique_id)) > 0",
            "valid_zip_prefix": "customer_zip_code_prefix RLIKE '^[0-9]{5}$'",
            "valid_state": r"customer_state RLIKE '^[A-Z]{2}$'",
        },
        "warning": {
            "city_present": "customer_city IS NOT NULL AND length(trim(customer_city)) > 0",
        },
        "info": ["customer_id is an order-level record; customer_unique_id is the real customer identity."],
    },
    "silver_products": {
        "critical": {
            "valid_product_id": "product_id IS NOT NULL AND length(trim(product_id)) > 0",
        },
        "warning": {
            "category_present": "product_category_name IS NOT NULL",
            "valid_weight": "product_weight_g IS NULL OR product_weight_g > 0",
            "valid_dimensions": (
                "product_length_cm IS NULL OR product_width_cm IS NULL OR product_height_cm IS NULL "
                "OR (product_length_cm > 0 AND product_width_cm > 0 AND product_height_cm > 0)"
            ),
        },
        "info": ["Products with missing categories stay in Silver with a dq_category_missing flag."],
    },
    "silver_sellers": {
        "critical": {
            "valid_seller_id": "seller_id IS NOT NULL AND length(trim(seller_id)) > 0",
            "valid_zip_prefix": "seller_zip_code_prefix RLIKE '^[0-9]{5}$'",
            "valid_state": r"seller_state RLIKE '^[A-Z]{2}$'",
        },
        "warning": {
            "city_present": "seller_city IS NOT NULL AND length(trim(seller_city)) > 0",
        },
        "info": [],
    },
    "silver_category_translation": {
        "critical": {
            "valid_category_name": "product_category_name IS NOT NULL AND length(trim(product_category_name)) > 0",
            "valid_category_name_english": "product_category_name_english IS NOT NULL AND length(trim(product_category_name_english)) > 0",
        },
        "warning": {},
        "info": ["Some product categories have no translation; monitored via the FK integrity check."],
    },
    "silver_geolocation": {
        "critical": {
            "valid_zip_prefix": "geolocation_zip_code_prefix RLIKE '^[0-9]{5}$'",
            "valid_latitude": "geolocation_lat IS NOT NULL AND geolocation_lat BETWEEN -90 AND 90",
            "valid_longitude": "geolocation_lng IS NOT NULL AND geolocation_lng BETWEEN -180 AND 180",
            "valid_state": r"geolocation_state RLIKE '^[A-Z]{2}$'",
        },
        "warning": {
            "city_present": "geolocation_city IS NOT NULL AND length(trim(geolocation_city)) > 0",
        },
        "info": [
            "Only exact duplicates are removed; ALL distinct coordinates per zip prefix are kept.",
            "Centroid computation and geographic standardization are deferred to the Gold phase.",
        ],
    },
    "silver_order_payments": {
        "critical": {
            "valid_order_id": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
            "valid_payment_sequential": "payment_sequential IS NOT NULL AND payment_sequential >= 1",
            "valid_payment_type": "payment_type IN ('credit_card','boleto','voucher','debit_card','not_defined')",
            "valid_payment_value": "payment_value IS NOT NULL AND payment_value >= 0",
        },
        "warning": {
            "valid_installments": "payment_installments IS NULL OR payment_installments >= 1",
        },
        "info": [],
    },
    "silver_order_reviews": {
        "critical": {
            "valid_review_id": "review_id IS NOT NULL AND length(trim(review_id)) > 0",
            "valid_order_id": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
            "valid_review_score": "review_score IS NOT NULL AND review_score BETWEEN 1 AND 5",
        },
        "warning": {
            "timestamps_present": "review_creation_date IS NOT NULL AND review_answer_timestamp IS NOT NULL",
        },
        "info": [
            "review_id is not guaranteed unique; the true key is (review_id, order_id).",
            "Reviews are at order level and must never be joined to order items (row multiplication risk).",
        ],
    },
}


# ------------------------------------------------------------------------------
# 8) Keys & relationships
# ------------------------------------------------------------------------------
# Primary (or composite) key per silver table - used by the uniqueness check.
# Geolocation has no natural key (exact-duplicate removal is sufficient).
# Note: review_id alone is not a key (duplicates are known to exist).
PK_COLUMNS = {
    "silver_orders": ["order_id"],
    "silver_order_items": ["order_id", "order_item_id"],
    "silver_customers": ["customer_id"],
    "silver_products": ["product_id"],
    "silver_sellers": ["seller_id"],
    "silver_category_translation": ["product_category_name"],
    "silver_geolocation": [],
    "silver_order_payments": ["order_id", "payment_sequential"],
    "silver_order_reviews": ["review_id", "order_id"],
}

# Foreign-key relationships checked by the informational FK integrity table.
FK_RELATIONSHIPS = [
    {"child": "silver_orders", "child_col": "customer_id", "parent": "silver_customers", "parent_col": "customer_id"},
    {"child": "silver_order_items", "child_col": "order_id", "parent": "silver_orders", "parent_col": "order_id"},
    {"child": "silver_order_items", "child_col": "product_id", "parent": "silver_products", "parent_col": "product_id"},
    {"child": "silver_order_items", "child_col": "seller_id", "parent": "silver_sellers", "parent_col": "seller_id"},
    {"child": "silver_order_payments", "child_col": "order_id", "parent": "silver_orders", "parent_col": "order_id"},
    {"child": "silver_order_reviews", "child_col": "order_id", "parent": "silver_orders", "parent_col": "order_id"},
    {"child": "silver_products", "child_col": "product_category_name", "parent": "silver_category_translation", "parent_col": "product_category_name"},
]


# ------------------------------------------------------------------------------
# 9) Gold layer configuration (dimensional model - galaxy schema)
# ------------------------------------------------------------------------------
# The Gold layer is a Kimball galaxy schema: 4 fact tables + 9 conformed
# dimensions, all built by SDP materialized views from the Silver tables.
# Surrogate keys are deterministic BIGINTs: xxhash64 over the natural key, so
# keys are stable across full rebuilds. Two reserved members exist everywhere:
#   -1 = Unknown (value exists in business terms but is missing in data)
#   -2 = Not Applicable (the attribute does not apply, e.g. milestone not reached)
GOLD_SCHEMA = "gold"
SEMANTIC_SCHEMA = "semantic"


def gold_table(name: str) -> str:
    """Fully qualified Gold table name (catalog.gold.<name>)."""
    return f"{CATALOG}.{GOLD_SCHEMA}.{name}"


def semantic_table(name: str) -> str:
    """Fully qualified name of a semantic-layer object (catalog.semantic.<name>)."""
    return f"{CATALOG}.{SEMANTIC_SCHEMA}.{name}"


# Reserved surrogate keys (never generated by xxhash64, which is >= 0).
UNKNOWN_KEY = -1
NOT_APPLICABLE_KEY = -2

# Far-future exclusive validity bound of the current SCD Type 2 version.
SCD_FAR_FUTURE = "2999-12-31 23:59:59"

# Default analysis window: January 2017 through August 2018 (inclusive).
ANALYSIS_WINDOW_START = "2017-01-01"
ANALYSIS_WINDOW_END_EXCLUSIVE = "2018-09-01"

# A seller is rankable for performance KPIs at >= 30 delivered orders.
SELLER_RANKABLE_MIN_DELIVERED_ORDERS = 30

# Brazilian state -> region and state full names (IBGE official mapping).
STATE_REGION = {
    "AC": "North", "AM": "North", "AP": "North", "PA": "North",
    "RO": "North", "RR": "North", "TO": "North",
    "AL": "Northeast", "BA": "Northeast", "CE": "Northeast", "MA": "Northeast",
    "PB": "Northeast", "PE": "Northeast", "PI": "Northeast", "RN": "Northeast",
    "SE": "Northeast",
    "DF": "Central-West", "GO": "Central-West", "MT": "Central-West", "MS": "Central-West",
    "ES": "Southeast", "MG": "Southeast", "RJ": "Southeast", "SP": "Southeast",
    "PR": "South", "RS": "South", "SC": "South",
}

STATE_NAME = {
    "AC": "Acre", "AL": "Alagoas", "AM": "Amazonas", "AP": "Amapa",
    "BA": "Bahia", "CE": "Ceara", "DF": "Distrito Federal", "ES": "Espirito Santo",
    "GO": "Goias", "MA": "Maranhao", "MG": "Minas Gerais", "MS": "Mato Grosso do Sul",
    "MT": "Mato Grosso", "PA": "Para", "PB": "Paraiba", "PE": "Pernambuco",
    "PI": "Piaui", "PR": "Parana", "RJ": "Rio de Janeiro", "RN": "Rio Grande do Norte",
    "RO": "Rondonia", "RR": "Roraima", "RS": "Rio Grande do Sul", "SC": "Santa Catarina",
    "SE": "Sergipe", "SP": "Sao Paulo", "TO": "Tocantins",
}

# Gold dataset registry (ONE table = ONE source file, same rule as Silver).
DIM_TABLES = [
    "dim_date", "dim_customer", "dim_geography", "dim_seller", "dim_product",
    "dim_category", "dim_order_status", "dim_payment_type", "dim_review",
]
FACT_TABLES = [
    "fact_order_item", "fact_order", "fact_order_payment", "fact_seller_order",
]
GOLD_TABLES = DIM_TABLES + FACT_TABLES

