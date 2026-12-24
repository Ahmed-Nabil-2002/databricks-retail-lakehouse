# -*- coding: utf-8 -*-
"""
===============================================================================
silver_order_reviews.py | Silver table: cleansed order reviews
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per review. Composite PK: (review_id, order_id).
Source: bronze_order_reviews (batch read).

Datasets defined in this file:
  * silver_order_reviews            - cleansed table (critical DQ rules)
  * silver_order_reviews_quarantine - rejected rows with reasons + JSON

Business logic (preserved from the previous implementation):
  * Review-level grain is preserved (never joined to order items here).
  * review_id is NOT assumed unique - the true key is (review_id, order_id);
    uniqueness is verified in silver_dq_pk_uniqueness.py.
  * Comment title/message are trimmed only; embedded newlines are valid.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp


def transform(df):
    """Complete cleansing and standardization logic for order reviews."""
    return (
        df.select(
            h.trim_str("review_id").alias("review_id"),
            h.trim_str("order_id").alias("order_id"),
            h.to_int("review_score").alias("review_score"),
            h.trim_str("review_comment_title").alias("review_comment_title"),
            h.trim_str("review_comment_message").alias("review_comment_message"),
            h.to_timestamp("review_creation_date").alias("review_creation_date"),
            h.to_timestamp("review_answer_timestamp").alias("review_answer_timestamp"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_order_reviews"),
    comment=(
        "Cleansed reviews: review-level grain preserved; review_id NOT assumed "
        "unique (uniqueness of (review_id, order_id) checked in the DQ layer); "
        "never joined to order items here."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_order_reviews"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_order_reviews"]["warning"])
def silver_order_reviews():
    return transform(spark.read.table(cfg.bronze_table("bronze_order_reviews")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_order_reviews"),
    comment=(
        "Quarantine companion of silver_order_reviews: records rejected by "
        "critical expectations (e.g. invalid review score), with violated "
        "rules and the full cleansed record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_order_reviews_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_order_reviews")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_order_reviews"]["critical"], "silver_order_reviews"
    )
