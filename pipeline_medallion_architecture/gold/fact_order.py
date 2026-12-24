# -*- coding: utf-8 -*-
"""
===============================================================================
fact_order.py | Gold fact: accumulating snapshot at order grain
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per order (unique key: order_id). Expected rows: 99,441,
INCLUDING the 775 orders that have no items (they keep their milestone dates,
status and payments; item measures are zero).

Accumulating snapshot: each lifecycle milestone (purchased, approved, handed
to carrier, delivered) has its own role-playing date key; unreached milestones
get the -2 Not Applicable member. Durations between milestones are stored as
measures; on-time/early flags compare actual vs estimated delivery.

Review: one review dimension key per order - the LATEST review (max
(review_creation_date, review_id, review_score) struct, deterministic).
Orders without any review get the -2 Not Applicable member.

NEVER sum order_price across orders for product revenue - use fact_order_item;
this table is for order-grain and fulfillment analysis.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("fact_order"),
    comment=(
        "Accumulating snapshot fact at order grain (99,441 rows including the "
        "775 itemless orders). One row per order_id. Role-playing date keys for "
        "every milestone (unreached = -2 Not Applicable); purchase-to-delivery "
        "durations and actual-vs-estimated flags as measures; latest-review key. "
        "Order-grain finance only - product revenue lives in fact_order_item."
    ),
)
def fact_order():
    orders = spark.read.table(cfg.silver_table("silver_orders"))
    customers = spark.read.table(cfg.silver_table("silver_customers")).select(
        "customer_id", "customer_unique_id"
    )
    items = spark.read.table(cfg.silver_table("silver_order_items"))
    payments = spark.read.table(cfg.silver_table("silver_order_payments"))
    reviews = spark.read.table(cfg.silver_table("silver_order_reviews"))

    dim_status = spark.read.table(cfg.gold_table("dim_order_status")).select(
        "order_status", "order_status_key"
    )
    dim_customer = spark.read.table(cfg.gold_table("dim_customer")).select(
        "customer_unique_id", "valid_from_ts", "valid_to_ts",
        "customer_key", "customer_durable_key", "customer_geography_key",
    )

    # ---- item aggregates (null-safe for the 775 itemless orders) -------------
    item_agg = items.groupBy("order_id").agg(
        F.count(F.lit(1)).alias("order_item_count"),
        F.countDistinct("seller_id").alias("order_seller_count"),
        F.countDistinct("product_id").alias("order_product_count"),
        F.sum("price").cast("decimal(12,2)").alias("order_price"),
        F.sum("freight_value").cast("decimal(12,2)").alias("order_freight"),
        F.avg("price").cast("decimal(12,2)").alias("order_avg_item_price"),
        F.max("price").cast("decimal(12,2)").alias("order_max_item_price"),
        F.max("shipping_limit_date").alias("shipping_limit_ts"),
    )

    # ---- payment aggregates (null-safe for the order without payments) ------
    pay_agg = payments.groupBy("order_id").agg(
        F.sum("payment_value").cast("decimal(12,2)").alias("payment_total"),
        F.count(F.lit(1)).alias("payment_count"),
        F.max("payment_installments").alias("payment_installments_max"),
        F.countDistinct("payment_type").alias("payment_types_count"),
        F.max(F.when(F.col("payment_type") == "voucher", F.lit(1)))
            .alias("used_voucher_flag"),
    )

    # ---- latest review per order (deterministic tie-break) --------------------
    review_agg = (
        reviews.groupBy("order_id")
        .agg(
            F.max(
                F.struct(
                    "review_creation_date", "review_id", "review_score"
                )
            ).alias("latest")
        )
        .select(
            "order_id",
            F.col("latest.review_id").alias("latest_review_id"),
            F.col("latest.review_score").alias("review_score"),
            F.col("latest.review_creation_date").alias("review_created_ts"),
        )
    )

    # ---- assemble -------------------------------------------------------------
    base = (
        orders
        .join(customers, on="customer_id")
        .join(item_agg, on="order_id", how="left")
        .join(pay_agg, on="order_id", how="left")
        .join(review_agg, on="order_id", how="left")
        .join(dim_status, on="order_status")
    )

    # Point-in-time SCD2 join (address version valid at purchase time).
    with_version = base.join(
        dim_customer,
        on=(
            (base["customer_unique_id"] == dim_customer["customer_unique_id"])
            & (base["order_purchase_timestamp"] >= dim_customer["valid_from_ts"])
            & (base["order_purchase_timestamp"] < dim_customer["valid_to_ts"])
        ),
        how="left",
    )

    delivered_days = (
        F.col("order_delivered_customer_date").cast("long")
        - F.col("order_purchase_timestamp").cast("long")
    ) / 86400.0
    estimated_days = (
        F.col("order_estimated_delivery_date").cast("long")
        - F.col("order_purchase_timestamp").cast("long")
    ) / 86400.0

    item_count = F.coalesce(F.col("order_item_count"), F.lit(0))
    seller_count = F.coalesce(F.col("order_seller_count"), F.lit(0))

    return with_version.select(
        "order_id",
        "customer_id",
        F.coalesce(dim_customer["customer_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_key"),
        F.coalesce(dim_customer["customer_durable_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_durable_key"),
        F.coalesce(dim_customer["customer_geography_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_geography_key"),
        "order_status_key",
        gh.date_key("order_purchase_timestamp").alias("purchase_date_key"),
        F.coalesce(gh.date_key("order_approved_at"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("approved_date_key"),
        F.coalesce(gh.date_key("shipping_limit_ts"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("shipping_limit_date_key"),
        F.coalesce(gh.date_key("order_delivered_carrier_date"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("carrier_date_key"),
        F.coalesce(gh.date_key("order_delivered_customer_date"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("delivered_date_key"),
        F.coalesce(gh.date_key("order_estimated_delivery_date"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("estimated_delivery_date_key"),
        F.coalesce(gh.date_key("review_created_ts"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("review_created_date_key"),
        F.when(
            F.col("latest_review_id").isNotNull(),
            gh.sk(F.col("latest_review_id"), F.col("order_id")),
        )
        .otherwise(F.lit(cfg.NOT_APPLICABLE_KEY))
        .alias("review_key"),
        # ---- order measures ----
        item_count.alias("order_item_count"),
        seller_count.alias("order_seller_count"),
        F.coalesce(F.col("order_product_count"), F.lit(0)).alias("order_product_count"),
        (item_count > 1).alias("is_multi_item"),
        (seller_count > 1).alias("is_multi_seller"),
        (item_count == 0).alias("has_no_items"),
        F.col("order_price"),
        F.col("order_freight"),
        (F.coalesce(F.col("order_price"), F.lit(0))
         + F.coalesce(F.col("order_freight"), F.lit(0))).cast("decimal(12,2)")
            .alias("order_value"),
        F.col("order_avg_item_price"),
        F.col("order_max_item_price"),
        F.col("payment_total"),
        F.col("payment_count"),
        F.col("payment_installments_max"),
        F.col("payment_types_count"),
        F.col("used_voucher_flag").isNotNull().alias("used_voucher"),
        F.col("review_score"),
        # ---- fulfillment durations and flags ----
        (
            (F.col("order_approved_at").cast("long")
             - F.col("order_purchase_timestamp").cast("long")) / 3600.0
        ).alias("approval_hours"),
        (
            (F.col("order_delivered_carrier_date").cast("long")
             - F.col("order_approved_at").cast("long")) / 3600.0
        ).alias("carrier_handover_hours"),
        (
            (F.col("order_delivered_customer_date").cast("long")
             - F.col("order_delivered_carrier_date").cast("long")) / 3600.0
        ).alias("transit_hours"),
        delivered_days.alias("total_delivery_days"),
        estimated_days.alias("estimated_delivery_days"),
        (delivered_days - estimated_days).alias("delivery_delay_days"),
        F.when(F.col("order_delivered_customer_date").isNull(), F.lit(None))
        .when(delivered_days <= estimated_days, F.lit(True))
        .otherwise(F.lit(False)).alias("is_delivered_on_time"),
        (
            F.col("order_delivered_customer_date").isNotNull()
            & (delivered_days < estimated_days)
        ).alias("is_delivered_early"),
    )
