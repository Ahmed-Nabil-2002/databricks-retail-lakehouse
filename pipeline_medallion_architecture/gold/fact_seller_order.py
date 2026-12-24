# -*- coding: utf-8 -*-
"""
===============================================================================
fact_seller_order.py | Gold fact: bridge fact at (order, seller) grain
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per distinct (order, seller) pair. Expected rows: 100,010
(112,650 order items roll up to this grain).

The galaxy-schema bridge between the sales constellation and seller
performance: seller revenue = SUM(seller_order_price) HERE. Stay in one grain
per analysis - mixing this grain with fact_order_item double counts.

Fulfillment accountability measure: is_handover_late = the seller's LAST
shipping limit in the order was earlier than the actual carrier handover
(or, for undelivered orders, earlier than now). Late handover = seller
fulfillment issue, early handover = carrier/logistics issue.

Degenerate identifiers: order_id, seller_id.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window


@dp.materialized_view(
    name=cfg.gold_table("fact_seller_order"),
    comment=(
        "Bridge fact at (order_id, seller_id) grain - 100,010 rows. Seller "
        "revenue = SUM(seller_order_price). is_handover_late flags whether the "
        "seller's last shipping limit passed before the actual carrier "
        "handover (seller accountability vs carrier accountability)."
    ),
)
def fact_seller_order():
    items = spark.read.table(cfg.silver_table("silver_order_items"))
    orders = spark.read.table(cfg.silver_table("silver_orders")).select(
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_delivered_carrier_date",
    )
    customers = spark.read.table(cfg.silver_table("silver_customers")).select(
        "customer_id", "customer_unique_id"
    )
    reviews = spark.read.table(cfg.silver_table("silver_order_reviews"))

    dim_seller = spark.read.table(cfg.gold_table("dim_seller")).select(
        "seller_id", "seller_key", "seller_geography_key"
    )
    dim_status = spark.read.table(cfg.gold_table("dim_order_status")).select(
        "order_status", "order_status_key"
    )
    dim_customer = spark.read.table(cfg.gold_table("dim_customer")).select(
        "customer_unique_id", "valid_from_ts", "valid_to_ts",
        "customer_key", "customer_durable_key",
    )

    # Latest review per order (deterministic tie-break), key at order grain.
    review_key = (
        reviews.groupBy("order_id")
        .agg(F.max(F.struct("review_creation_date", "review_id")).alias("latest"))
        .select(
            "order_id",
            F.col("latest.review_id").alias("latest_review_id"),
        )
    )

    base = (
        items
        .join(orders, on="order_id")
        .join(customers, on="customer_id")
        .join(dim_seller, on="seller_id")
        .join(dim_status, on="order_status")
    )

    pair = base.groupBy("order_id", "seller_id").agg(
        F.count(F.lit(1)).alias("seller_order_item_count"),
        F.countDistinct("product_id").alias("seller_order_product_count"),
        F.sum("price").cast("decimal(12,2)").alias("seller_order_price"),
        F.sum("freight_value").cast("decimal(12,2)").alias("seller_order_freight"),
        F.max("shipping_limit_date").alias("seller_last_shipping_limit"),
        F.first("order_status_key").alias("order_status_key"),
        F.first("order_purchase_timestamp").alias("purchase_ts"),
        F.first("order_delivered_carrier_date").alias("carrier_ts"),
        F.first("customer_unique_id").alias("customer_unique_id"),
        F.first("seller_key").alias("seller_key"),
        F.first("seller_geography_key").alias("seller_geography_key"),
    )

    # Sellers per order, for share-of-order and single-seller analytics.
    w_order = Window.partitionBy("order_id")
    pair = (
        pair
        .withColumn("order_seller_count", F.count(F.lit(1)).over(w_order))
        .withColumn("order_price_total", F.sum("seller_order_price").over(w_order))
    )

    # Point-in-time SCD2 join (address version valid at purchase time).
    with_version = pair.join(
        dim_customer,
        on=(
            (pair["customer_unique_id"] == dim_customer["customer_unique_id"])
            & (pair["purchase_ts"] >= dim_customer["valid_from_ts"])
            & (pair["purchase_ts"] < dim_customer["valid_to_ts"])
        ),
        how="left",
    )

    enriched = with_version.join(review_key, on="order_id", how="left")

    handover_reference = F.coalesce(F.col("carrier_ts"), F.current_timestamp())

    return enriched.select(
        "order_id",
        "seller_id",
        "seller_key",
        F.coalesce(F.col("seller_geography_key"), F.lit(cfg.UNKNOWN_KEY))
            .alias("seller_geography_key"),
        F.coalesce(dim_customer["customer_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_key"),
        F.coalesce(dim_customer["customer_durable_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_durable_key"),
        "order_status_key",
        F.coalesce(gh.date_key("purchase_ts"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("purchase_date_key"),
        F.when(
            F.col("latest_review_id").isNotNull(),
            gh.sk(F.col("latest_review_id"), F.col("order_id")),
        )
        .otherwise(F.lit(cfg.NOT_APPLICABLE_KEY))
        .alias("review_key"),
        "seller_order_item_count",
        "seller_order_product_count",
        "seller_order_price",
        "seller_order_freight",
        (F.col("seller_order_price") + F.col("seller_order_freight"))
            .cast("decimal(12,2)").alias("seller_order_total"),
        (
            F.col("seller_order_price")
            / F.when(F.col("order_price_total") > 0, F.col("order_price_total"))
        ).cast("decimal(6,4)").alias("seller_order_share"),
        (F.col("order_seller_count") == 1).alias("is_only_seller"),
        (F.col("seller_order_item_count") > 1).alias("is_multi_item_pair"),
        (
            F.col("seller_last_shipping_limit").isNotNull()
            & (F.col("seller_last_shipping_limit") < handover_reference)
        ).alias("is_handover_late"),
    )
