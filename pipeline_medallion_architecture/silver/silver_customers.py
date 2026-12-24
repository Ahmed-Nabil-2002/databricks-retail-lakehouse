# -*- coding: utf-8 -*-
"""
===============================================================================
silver_customers.py | Silver table: cleansed customers
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per order-level customer record. PK: customer_id.
Source: bronze_customers (batch read).

Datasets defined in this file:
  * silver_customers            - cleansed table (critical DQ rules)
  * silver_customers_quarantine - rejected rows with reasons + full JSON

Business logic (preserved from the previous implementation):
  * customer_id is the order-level record key; customer_unique_id is the
    true customer identity (both are stored, with NO SCD Type 2).
  * Zip prefixes are standardized to 5-character strings.
  * State codes are upper-cased; exact duplicates are removed.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for customers."""
    return (
        df.select(
            h.trim_str("customer_id").alias("customer_id"),
            h.trim_str("customer_unique_id").alias("customer_unique_id"),
            h.zip5("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
            h.trim_str("customer_city").alias("customer_city"),
            h.upper_state("customer_state").alias("customer_state"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_customers"),
    comment=(
        "Cleansed customers: order-level customer records. customer_unique_id "
        "preserved as the true customer identity; no SCD Type 2. "
        "Zip prefixes standardized to 5-char strings."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_customers"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_customers"]["warning"])
def silver_customers():
    return transform(spark.read.table(cfg.bronze_table("bronze_customers")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_customers"),
    comment=(
        "Quarantine companion of silver_customers: records rejected by "
        "critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_customers_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_customers")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_customers"]["critical"], "silver_customers"
    )
