# -*- coding: utf-8 -*-
"""
===============================================================================
silver_sellers.py | Silver table: cleansed sellers
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per seller. PK: seller_id.
Source: bronze_sellers (batch read).

Datasets defined in this file:
  * silver_sellers            - cleansed table (critical DQ rules)
  * silver_sellers_quarantine - rejected rows with reasons + full JSON

Business logic (preserved from the previous implementation):
  * Geographic fields standardized exactly like the customers table
    (5-char zip prefix strings, upper-case state codes).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for sellers."""
    return (
        df.select(
            h.trim_str("seller_id").alias("seller_id"),
            h.zip5("seller_zip_code_prefix").alias("seller_zip_code_prefix"),
            h.trim_str("seller_city").alias("seller_city"),
            h.upper_state("seller_state").alias("seller_state"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_sellers"),
    comment=(
        "Cleansed sellers: standardized attributes and geographic fields "
        "(5-char zip prefix strings, upper state codes)."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_sellers"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_sellers"]["warning"])
def silver_sellers():
    return transform(spark.read.table(cfg.bronze_table("bronze_sellers")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_sellers"),
    comment=(
        "Quarantine companion of silver_sellers: records rejected by "
        "critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_sellers_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_sellers")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_sellers"]["critical"], "silver_sellers"
    )
