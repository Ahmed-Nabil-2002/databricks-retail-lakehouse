# -*- coding: utf-8 -*-
"""
===============================================================================
silver_orders.py | Silver table: cleansed orders
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per order. Source: bronze_orders (batch read).

Datasets defined in this file:
  * silver_orders            - cleansed table (critical DQ rules enforced)
  * silver_orders_quarantine - rows rejected by critical rules, captured
    with reasons and the full record as JSON

Business logic (preserved from the previous implementation):
  * All lifecycle timestamps are cast to TIMESTAMP.
  * order_status is stored trimmed and lower-cased.
  * Missing or inconsistent lifecycle values are documented via dq_* flag
    columns (flagged, not rejected).
  * Exact duplicates are removed; lineage columns are preserved.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def transform(df):
    """Complete cleansing and standardization logic for orders."""
    return (
        df.select(
            h.trim_str("order_id").alias("order_id"),
            h.trim_str("customer_id").alias("customer_id"),
            h.lower_str("order_status").alias("order_status"),
            h.to_timestamp("order_purchase_timestamp").alias("order_purchase_timestamp"),
            h.to_timestamp("order_approved_at").alias("order_approved_at"),
            h.to_timestamp("order_delivered_carrier_date").alias("order_delivered_carrier_date"),
            h.to_timestamp("order_delivered_customer_date").alias("order_delivered_customer_date"),
            h.to_timestamp("order_estimated_delivery_date").alias("order_estimated_delivery_date"),
            *h.lineage_columns(df),
        )
        .withColumn("dq_approved_at_missing", F.col("order_approved_at").isNull())
        .withColumn("dq_delivered_carrier_missing", F.col("order_delivered_carrier_date").isNull())
        .withColumn("dq_delivered_customer_missing", F.col("order_delivered_customer_date").isNull())
        .withColumn(
            "dq_lifecycle_inconsistent",
            (F.col("order_status") == "delivered") & F.col("order_delivered_customer_date").isNull(),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_orders"),
    comment=(
        "Cleansed orders: typed lifecycle timestamps, DQ flags for missing/"
        "inconsistent lifecycle, order_status preserved. Grain: 1 row per order."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_orders"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_orders"]["warning"])
def silver_orders():
    return transform(spark.read.table(cfg.bronze_table("bronze_orders")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_orders"),
    comment=(
        "Quarantine companion of silver_orders: every record rejected by a "
        "critical expectation, captured with the violated rules and the full "
        "cleansed record as JSON for traceability. Bronze always keeps the raw row."
    ),
)
def silver_orders_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_orders")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_orders"]["critical"], "silver_orders"
    )
