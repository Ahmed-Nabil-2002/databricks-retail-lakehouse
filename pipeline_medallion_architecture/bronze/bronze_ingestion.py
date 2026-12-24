# -*- coding: utf-8 -*-
"""
===============================================================================
bronze_ingestion.py | Bronze Layer - Auto Loader Ingestion
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Each bronze table reads its own dedicated folder inside the raw_files volume:

    /Volumes/olist_ecommerce_catalog/landing/raw_files/<source_table>/

Design decisions:

 1. One Auto Loader stream per source table, each loading ONLY its own
    dedicated folder - no fileNamePattern filtering is needed anymore
    (folder isolation replaced it).
 2. CSV and JSON sources are ingested as ALL-STRING ("raw truth") on
    purpose: zip-code leading zeros survive, no type guessing happens at
    ingestion, and the Silver layer owns all type casting. Parquet sources
    keep their embedded native schema.
 3. Schema inference is enabled; a _rescued_data column captures any
    column or type mismatch instead of losing that data.
 4. Schema evolution mode is addNewColumns: a new column in a source file
    pauses the stream once, gets added, and processing resumes.
 5. Checkpointing and schema tracking are managed entirely by SDP - the code
    never sets cloudFiles.schemaLocation or checkpoint locations.
 6. Auto Loader is exactly-once per file: pipeline restarts never duplicate
    rows (idempotent), and no full reload is required.
 7. Every table stores ingestion metadata (file path, file name, file
    modification time, file size, ingestion timestamp) for full
    traceability.

The stream builder itself lives in 03_configuration/pipeline_helpers.py
(generic, shared logic); this file only declares the nine tables.
===============================================================================
"""

import importlib

# Shared config and helpers - the pipeline root is on sys.path in SDP.
cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


# ==============================================================================
# 1) bronze_geolocation - Parquet
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_geolocation"),
    comment=(
        "Raw geolocation: zip-prefix coordinates/city/state. "
        "Auto Loader ingestion from raw_files/olist_geolocation_dataset/."
    ),
)
def bronze_geolocation():
    return h.bronze_ingest("bronze_geolocation")


# ==============================================================================
# 2) bronze_order_items - Parquet
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_order_items"),
    comment=(
        "Raw order items (item-level grain). "
        "Auto Loader ingestion from raw_files/olist_order_items_dataset/."
    ),
)
def bronze_order_items():
    return h.bronze_ingest("bronze_order_items")


# ==============================================================================
# 3) bronze_orders - Parquet
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_orders"),
    comment=(
        "Raw orders with lifecycle timestamps and status. "
        "Auto Loader ingestion from raw_files/olist_orders_dataset/."
    ),
)
def bronze_orders():
    return h.bronze_ingest("bronze_orders")


# ==============================================================================
# 4) bronze_products - JSON
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_products"),
    comment=(
        "Raw products (misspelled source columns preserved as-is). "
        "Auto Loader ingestion from raw_files/olist_products_dataset/."
    ),
)
def bronze_products():
    return h.bronze_ingest("bronze_products")


# ==============================================================================
# 5) bronze_sellers - JSON
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_sellers"),
    comment=(
        "Raw sellers with geographic attributes. "
        "Auto Loader ingestion from raw_files/olist_sellers_dataset/."
    ),
)
def bronze_sellers():
    return h.bronze_ingest("bronze_sellers")


# ==============================================================================
# 6) bronze_category_translation - JSON
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_category_translation"),
    comment=(
        "Raw Portuguese->English category name translation. "
        "Auto Loader ingestion from raw_files/product_category_name_translation/."
    ),
)
def bronze_category_translation():
    return h.bronze_ingest("bronze_category_translation")


# ==============================================================================
# 7) bronze_customers - CSV
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_customers"),
    comment=(
        "Raw order-level customer records (all columns STRING to preserve "
        "zip leading zeros). Auto Loader ingestion from "
        "raw_files/olist_customers_dataset/."
    ),
)
def bronze_customers():
    return h.bronze_ingest("bronze_customers")


# ==============================================================================
# 8) bronze_order_payments - CSV
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_order_payments"),
    comment=(
        "Raw order payments (payment instrument grain). "
        "Auto Loader ingestion from raw_files/olist_order_payments_dataset/."
    ),
)
def bronze_order_payments():
    return h.bronze_ingest("bronze_order_payments")


# ==============================================================================
# 9) bronze_order_reviews - CSV (multiLine: comment messages span lines)
# ==============================================================================
@dp.table(
    name=cfg.bronze_table("bronze_order_reviews"),
    comment=(
        "Raw order-level reviews (multiLine CSV; comment messages may span "
        "lines). Auto Loader ingestion from raw_files/olist_order_reviews_dataset/."
    ),
)
def bronze_order_reviews():
    return h.bronze_ingest("bronze_order_reviews")
