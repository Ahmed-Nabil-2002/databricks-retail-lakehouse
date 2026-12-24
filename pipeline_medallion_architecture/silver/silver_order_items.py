# -*- coding: utf-8 -*-
"""
===============================================================================
silver_order_items.py | Silver table: cleansed order items
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per order line item. Composite PK: (order_id, order_item_id).
Source: bronze_order_items (batch read).

Datasets defined in this file:
  * silver_order_items            - cleansed table (critical DQ rules)
  * silver_order_items_quarantine - rejected rows with reasons + full JSON

Business logic (preserved from the previous implementation):
  * Item-level grain is preserved - no aggregation of items into orders.
  * price and freight_value are stored as separate DECIMAL measures.
  * order_item_id is the line number inside the order (not a quantity).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for order items."""
    return (
        df.select(
            h.trim_str("order_id").alias("order_id"),
            h.to_int("order_item_id").alias("order_item_id"),
            h.trim_str("product_id").alias("product_id"),
            h.trim_str("seller_id").alias("seller_id"),
            h.to_timestamp("shipping_limit_date").alias("shipping_limit_date"),
            h.to_decimal("price").alias("price"),
            h.to_decimal("freight_value").alias("freight_value"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_order_items"),
    comment=(
        "Cleansed order items: item-level grain preserved, PK (order_id, "
        "order_item_id), typed price/freight measures. No aggregation to orders."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_order_items"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_order_items"]["warning"])
def silver_order_items():
    return transform(spark.read.table(cfg.bronze_table("bronze_order_items")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_order_items"),
    comment=(
        "Quarantine companion of silver_order_items: records rejected by "
        "critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_order_items_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_order_items")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_order_items"]["critical"], "silver_order_items"
    )
