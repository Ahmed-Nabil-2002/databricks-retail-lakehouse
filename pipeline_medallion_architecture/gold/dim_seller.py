# -*- coding: utf-8 -*-
"""
===============================================================================
dim_seller.py | Gold dimension: seller
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per seller (natural key: seller_id).

Performance attributes (derived from Silver, NOT from Gold facts - no
circular dependency): lifetime delivered orders, first/last sale dates, and
the seller_volume_tier analytic band. A seller is rankable for performance
KPIs at >= 30 delivered orders (is_rankable_seller).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("dim_seller"),
    comment=(
        "Seller dimension, one row per seller_id. seller_volume_tier and "
        "lifetime_delivered_orders are derived from Silver order items/orders; "
        "is_rankable_seller requires >= 30 delivered orders. "
        "seller_geography_key links to dim_geography by zip prefix."
    ),
)
def dim_seller():
    sellers = spark.read.table(cfg.silver_table("silver_sellers"))
    items = spark.read.table(cfg.silver_table("silver_order_items"))
    orders = spark.read.table(cfg.silver_table("silver_orders"))\
        .select("order_id", "order_status", "order_purchase_timestamp")

    sales = (
        items.join(orders, on="order_id")
        .groupBy("seller_id")
        .agg(
            F.min("order_purchase_timestamp").alias("first_sale_ts"),
            F.max("order_purchase_timestamp").alias("last_sale_ts"),
            F.countDistinct(
                F.when(F.col("order_status") == "delivered", F.col("order_id"))
            ).alias("delivered_orders"),
        )
    )

    joined = sellers.join(sales, on="seller_id", how="left")
    delivered = F.coalesce(F.col("delivered_orders"), F.lit(0))

    return joined.select(
        gh.sk("seller_id").alias("seller_key"),
        F.col("seller_id"),
        F.col("seller_city"),
        F.col("seller_state"),
        gh.region(F.col("seller_state")).alias("seller_region"),
        gh.sk("seller_zip_code_prefix").alias("seller_geography_key"),
        delivered.alias("lifetime_delivered_orders"),
        F.when(delivered == 0, F.lit("inactive (0 delivered)"))
        .when(delivered < 10, F.lit("emerging (<10)"))
        .when(delivered < cfg.SELLER_RANKABLE_MIN_DELIVERED_ORDERS,
              F.lit("growing (10-29)"))
        .when(delivered < 100, F.lit("established (30-99)"))
        .otherwise(F.lit("top (>=100)"))
        .alias("seller_volume_tier"),
        (delivered >= cfg.SELLER_RANKABLE_MIN_DELIVERED_ORDERS)
            .alias("is_rankable_seller"),
        F.col("first_sale_ts").cast("date").alias("first_sale_date"),
        F.col("last_sale_ts").cast("date").alias("last_sale_date"),
    )
