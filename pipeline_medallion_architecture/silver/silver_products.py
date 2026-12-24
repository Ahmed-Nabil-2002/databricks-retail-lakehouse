# -*- coding: utf-8 -*-
"""
===============================================================================
silver_products.py | Silver table: cleansed products
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per product. PK: product_id.
Source: bronze_products (batch read).

Datasets defined in this file:
  * silver_products            - cleansed table (critical DQ rules)
  * silver_products_quarantine - rejected rows with reasons + full JSON

Business logic (preserved from the previous implementation):
  * Misspelled source column names are corrected here ONLY (see
    COLUMN_RENAME_MAP in project_config.py); Bronze keeps the original
    names. The coalesce protects against a source that already uses the
    corrected spelling.
  * A missing category stays NULL with a dq_category_missing flag
    (flagged, not rejected).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def transform(df):
    """Complete cleansing and standardization logic for products."""
    existing = set(df.columns)

    # Handle the known source misspellings (lenght -> length) defensively:
    # coalesce the misspelled and corrected spellings when present.
    name_length = F.coalesce(
        F.col("product_name_lenght") if "product_name_lenght" in existing else F.lit(None),
        F.col("product_name_length") if "product_name_length" in existing else F.lit(None),
    )
    desc_length = F.coalesce(
        F.col("product_description_lenght") if "product_description_lenght" in existing else F.lit(None),
        F.col("product_description_length") if "product_description_length" in existing else F.lit(None),
    )

    return (
        df.select(
            h.trim_str("product_id").alias("product_id"),
            h.trim_str("product_category_name").alias("product_category_name"),
            name_length.cast("int").alias("product_name_length"),
            desc_length.cast("int").alias("product_description_length"),
            h.to_int("product_photos_qty").alias("product_photos_qty"),
            h.to_int("product_weight_g").alias("product_weight_g"),
            h.to_int("product_length_cm").alias("product_length_cm"),
            h.to_int("product_height_cm").alias("product_height_cm"),
            h.to_int("product_width_cm").alias("product_width_cm"),
            *h.lineage_columns(df),
        )
        .withColumn("dq_category_missing", F.col("product_category_name").isNull())
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_products"),
    comment=(
        "Cleansed products: source misspelled columns renamed (documented in "
        "data dictionary), typed attributes, missing categories flagged not rejected."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_products"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_products"]["warning"])
def silver_products():
    return transform(spark.read.table(cfg.bronze_table("bronze_products")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_products"),
    comment=(
        "Quarantine companion of silver_products: records rejected by "
        "critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_products_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_products")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_products"]["critical"], "silver_products"
    )
