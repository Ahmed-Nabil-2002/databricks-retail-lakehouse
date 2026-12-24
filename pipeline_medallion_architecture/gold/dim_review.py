# -*- coding: utf-8 -*-
"""
===============================================================================
dim_review.py | Gold dimension: order review
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per review (natural key: review_id + order_id - review_id
alone is NOT unique in the Olist data), plus the Not Applicable member
(review_key = -2) used by fact_order for orders without a review.

The free-text comment title/message stay in the original Portuguese exactly
as delivered - no translation is invented. created_before_delivery compares
the review creation timestamp with the order's actual delivery date.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("dim_review"),
    comment=(
        "Review dimension, one row per (review_id, order_id) - review_id alone "
        "is not unique. Comment text is kept in the original Portuguese. "
        "review_sentiment_band groups the 1-5 score. Not Applicable member "
        "(-2) is used by fact_order for orders without a review."
    ),
)
def dim_review():
    reviews = spark.read.table(cfg.silver_table("silver_order_reviews"))
    orders = spark.read.table(cfg.silver_table("silver_orders"))\
        .select("order_id", "order_delivered_customer_date")

    joined = reviews.join(orders, on="order_id", how="left")

    known = joined.select(
        gh.sk("review_id", "order_id").alias("review_key"),
        F.col("review_id"),
        F.col("order_id"),
        F.col("review_score"),
        F.when(F.col("review_score") <= 2, F.lit("negative"))
        .when(F.col("review_score") == 3, F.lit("neutral"))
        .otherwise(F.lit("positive"))
        .alias("review_sentiment_band"),
        (F.length(F.trim(F.coalesce(F.col("review_comment_title"), F.lit("")))) > 0)
            .alias("has_title"),
        (F.length(F.trim(F.coalesce(F.col("review_comment_message"), F.lit("")))) > 0)
            .alias("has_message"),
        F.col("review_comment_title").alias("comment_title"),
        F.col("review_comment_message").alias("comment_message"),
        F.col("review_creation_date").alias("created_timestamp"),
        F.col("review_answer_timestamp").alias("answered_timestamp"),
        (
            F.col("order_delivered_customer_date").isNotNull()
            & (F.col("review_creation_date") < F.col("order_delivered_customer_date"))
        ).alias("created_before_delivery"),
    )

    not_applicable = spark.range(1).select(
        F.lit(cfg.NOT_APPLICABLE_KEY).alias("review_key"),
        F.lit(None).cast("string").alias("review_id"),
        F.lit(None).cast("string").alias("order_id"),
        F.lit(None).cast("int").alias("review_score"),
        F.lit("Not Applicable").alias("review_sentiment_band"),
        F.lit(False).alias("has_title"),
        F.lit(False).alias("has_message"),
        F.lit(None).cast("string").alias("comment_title"),
        F.lit(None).cast("string").alias("comment_message"),
        F.lit(None).cast("timestamp").alias("created_timestamp"),
        F.lit(None).cast("timestamp").alias("answered_timestamp"),
        F.lit(False).alias("created_before_delivery"),
    )

    return known.unionByName(not_applicable)
