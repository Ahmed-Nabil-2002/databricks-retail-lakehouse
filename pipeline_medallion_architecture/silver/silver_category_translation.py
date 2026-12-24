# -*- coding: utf-8 -*-
"""
===============================================================================
silver_category_translation.py | Silver table: cleansed category translation
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per product category. PK: product_category_name.
Source: bronze_category_translation (batch read).

Datasets defined in this file:
  * silver_category_translation            - cleansed table (critical DQ rules)
  * silver_category_translation_quarantine - rejected rows with reasons + JSON

Business logic (preserved from the previous implementation):
  * Small reference table: Portuguese -> English category names, trimmed.
  * Known Olist finding: some product categories have no translation;
    monitored via silver_dq_fk_integrity (not a rejection).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for category translation."""
    return (
        df.select(
            h.trim_str("product_category_name").alias("product_category_name"),
            h.trim_str("product_category_name_english").alias("product_category_name_english"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_category_translation"),
    comment="Cleansed reference table: Portuguese -> English category name translation.",
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_category_translation"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_category_translation"]["warning"])
def silver_category_translation():
    return transform(spark.read.table(cfg.bronze_table("bronze_category_translation")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_category_translation"),
    comment=(
        "Quarantine companion of silver_category_translation: records rejected "
        "by critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_category_translation_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_category_translation")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_category_translation"]["critical"],
        "silver_category_translation",
    )
