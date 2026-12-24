# -*- coding: utf-8 -*-
"""
===============================================================================
dim_date.py | Gold dimension: conformed calendar date
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per calendar day covered by the data, plus two reserved
members (date_key = -1 Unknown, date_key = -2 Not Applicable) so that no
ever-in-progress fact date key is ever NULL or orphaned.

date_key is the YYYYMMDD integer of the day (e.g. 20170815) - it is both the
surrogate key and a directly human-readable smart key, and it supports all
seven role-playing date roles of fact_order (purchase, approved, shipping
limit, carrier handover, delivered, estimated delivery, review created).

The day spine is derived deterministically from the actual minimum and
maximum dates observed across every timestamp column that facts will key on,
so every fact date key has a matching dimension row by construction.

SCD: none (static calendar attributes). Analysis window: 2017-01-01 through
2018-08-31 (is_in_analysis_window flag - the default filter for KPIs).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def _observed_dates():
    """Every distinct date any fact date key can be derived from."""
    orders = spark.read.table(cfg.silver_table("silver_orders"))
    parts = [
        orders.select(F.col(c).cast("date").alias("d"))
        for c in [
            "order_purchase_timestamp", "order_approved_at",
            "order_delivered_carrier_date", "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ]
    ]
    items = spark.read.table(cfg.silver_table("silver_order_items"))
    parts.append(items.select(F.col("shipping_limit_date").cast("date").alias("d")))
    reviews = spark.read.table(cfg.silver_table("silver_order_reviews"))
    parts.append(reviews.select(F.col("review_creation_date").cast("date").alias("d")))
    parts.append(reviews.select(F.col("review_answer_timestamp").cast("date").alias("d")))

    df = parts[0]
    for p in parts[1:]:
        df = df.unionAll(p)
    return df.where("d IS NOT NULL").distinct()


def _calendar_attributes():
    spine = _observed_dates().agg(
        F.min("d").alias("mn"), F.max("d").alias("mx")
    ).select(
        F.explode(F.sequence(F.col("mn"), F.col("mx"), F.expr("INTERVAL 1 DAY")))
            .alias("date_value")
    )

    d = F.col("date_value")
    return spine.select(
        gh.date_key(d).alias("date_key"),
        d.alias("date"),
        F.year(d).alias("year"),
        F.concat_ws("", F.year(d), F.lit("Q"), F.quarter(d)).alias("year_quarter"),
        F.concat_ws("", F.year(d), F.lit("H"),
                    F.when(F.quarter(d) <= 2, F.lit(1)).otherwise(F.lit(2))).alias("year_half"),
        gh.month_name(d).alias("month_name"),
        F.date_format(d, "yyyy-MM").alias("year_month"),
        F.lit(None).cast("string").alias("date_label"),
        F.weekofyear(d).alias("iso_week"),
        F.date_format(d, "EEEE").alias("day_name"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
        (
            (d >= F.to_date(F.lit(cfg.ANALYSIS_WINDOW_START)))
            & (d < F.to_date(F.lit(cfg.ANALYSIS_WINDOW_END_EXCLUSIVE)))
        ).alias("is_in_analysis_window"),
        d.between(F.lit("2017-11-20"), F.lit("2017-11-26"))
            .alias("is_black_friday_week_2017"),
    )


def _reserved_members():
    """-1 Unknown and -2 Not Applicable, so milestone keys never orphan."""
    return spark.range(2).select(
        F.when(F.col("id") == 0, F.lit(cfg.UNKNOWN_KEY))
         .otherwise(F.lit(cfg.NOT_APPLICABLE_KEY)).alias("date_key"),
        F.lit(None).cast("date").alias("date"),
        F.when(F.col("id") == 0, F.lit("Unknown"))
         .otherwise(F.lit("Not Applicable")).alias("date_label"),
        *[F.lit(None).cast(t).alias(c) for c, t in [
            ("year", "int"), ("year_quarter", "string"), ("year_half", "string"),
            ("month_name", "string"), ("year_month", "string"),
            ("iso_week", "int"), ("day_name", "string"),
        ]],
        F.lit(False).alias("is_weekend"),
        F.lit(False).alias("is_in_analysis_window"),
        F.lit(False).alias("is_black_friday_week_2017"),
    )


@dp.materialized_view(
    name=cfg.gold_table("dim_date"),
    comment=(
        "Conformed calendar dimension. Grain: one row per day plus two reserved "
        "members (-1 Unknown, -2 Not Applicable). date_key = YYYYMMDD integer; "
        "supports all seven role-playing date roles of fact_order. "
        "is_in_analysis_window flags the default KPI window 2017-01-01..2018-08-31."
    ),
)
def dim_date():
    return _calendar_attributes().unionByName(_reserved_members())
