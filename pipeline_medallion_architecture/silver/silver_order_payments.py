# -*- coding: utf-8 -*-
"""
===============================================================================
silver_order_payments.py | Silver table: cleansed order payments
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per payment instrument. Composite PK: (order_id,
payment_sequential). Source: bronze_order_payments (batch read).

Datasets defined in this file:
  * silver_order_payments            - cleansed table (critical DQ rules)
  * silver_order_payments_quarantine - rejected rows with reasons + JSON

Business logic (preserved from the previous implementation):
  * Payment-instrument grain is preserved (an order may have several).
  * payment_type is lower-cased; values are validated against the
    reference list in project_config.py.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for order payments."""
    return (
        df.select(
            h.trim_str("order_id").alias("order_id"),
            h.to_int("payment_sequential").alias("payment_sequential"),
            h.lower_str("payment_type").alias("payment_type"),
            h.to_int("payment_installments").alias("payment_installments"),
            h.to_decimal("payment_value").alias("payment_value"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_order_payments"),
    comment=(
        "Cleansed payments: payment-instrument grain preserved, PK (order_id, "
        "payment_sequential), typed values and installments."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_order_payments"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_order_payments"]["warning"])
def silver_order_payments():
    return transform(spark.read.table(cfg.bronze_table("bronze_order_payments")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_order_payments"),
    comment=(
        "Quarantine companion of silver_order_payments: records rejected by "
        "critical expectations, with violated rules and the full cleansed "
        "record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_order_payments_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_order_payments")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_order_payments"]["critical"], "silver_order_payments"
    )
