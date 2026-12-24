# -*- coding: utf-8 -*-
"""
===============================================================================
fact_order_item.py | Gold fact: transaction fact at order-line grain
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one unit of one product sold by one seller within one order.
Unique key: order_id + order_item_id (degenerate identifiers kept in the
fact). Expected rows: 112,650 (every Silver order line).

The primary source for product, category, seller, and item-level sales and
freight analysis. The customer key points at the dim_customer address
version VALID AT PURCHASE TIME (SCD Type 2 point-in-time join).

Measures: item_price, item_freight_value, item_total_value (price + freight),
item_quantity (1 per row), is_same_state (customer and seller in the same
state at purchase). Product sales = SUM(item_price); freight =
SUM(item_freight_value) - NEVER mix them.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("fact_order_item"),
    comment=(
        "Transaction fact at order-line grain (order_id + order_item_id; "
        "112,650 rows). Product sales = SUM(item_price), freight = "
        "SUM(item_freight_value), order line total = item_price + "
        "item_freight_value. customer_key is the address version valid at "
        "purchase time. This is the home fact for item/product/category/seller "
        "level analysis."
    ),
)
def fact_order_item():
    items = spark.read.table(cfg.silver_table("silver_order_items"))
    orders = spark.read.table(cfg.silver_table("silver_orders")).select(
        "order_id", "customer_id", "order_status", "order_purchase_timestamp"
    )
    customers = spark.read.table(cfg.silver_table("silver_customers")).select(
        "customer_id", "customer_unique_id", "customer_state"
    )

    dim_product = spark.read.table(cfg.gold_table("dim_product")).select(
        "product_id", "product_key", "category_key"
    )
    dim_seller = spark.read.table(cfg.gold_table("dim_seller")).select(
        "seller_id", "seller_key", "seller_state", "seller_geography_key"
    )
    dim_status = spark.read.table(cfg.gold_table("dim_order_status")).select(
        "order_status", "order_status_key"
    )
    dim_customer = spark.read.table(cfg.gold_table("dim_customer")).select(
        "customer_unique_id", "valid_from_ts", "valid_to_ts",
        "customer_key", "customer_geography_key",
    )

    base = (
        items
        .join(orders, on="order_id")
        .join(customers, on="customer_id")
        .join(dim_product, on="product_id")
        .join(dim_seller, on="seller_id")
        .join(dim_status, on="order_status")
    )

    # Point-in-time SCD2 join: the address version valid at purchase time.
    with_version = base.join(
        dim_customer,
        on=(
            (base["customer_unique_id"] == dim_customer["customer_unique_id"])
            & (base["order_purchase_timestamp"] >= dim_customer["valid_from_ts"])
            & (base["order_purchase_timestamp"] < dim_customer["valid_to_ts"])
        ),
        how="left",
    )

    return with_version.select(
        F.col("order_id"),
        F.col("order_item_id"),
        F.col("product_key"),
        F.col("category_key"),
        F.col("seller_key"),
        F.coalesce(dim_customer["customer_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_key"),
        F.coalesce(dim_customer["customer_geography_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_geography_key"),
        F.coalesce(F.col("seller_geography_key"), F.lit(cfg.UNKNOWN_KEY))
            .alias("seller_geography_key"),
        F.col("order_status_key"),
        F.coalesce(gh.date_key("order_purchase_timestamp"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("purchase_date_key"),
        F.coalesce(gh.date_key("shipping_limit_date"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("shipping_limit_date_key"),
        F.col("price").cast("decimal(12,2)").alias("item_price"),
        F.col("freight_value").cast("decimal(12,2)").alias("item_freight_value"),
        (F.col("price") + F.col("freight_value")).cast("decimal(12,2)")
            .alias("item_total_value"),
        F.lit(1).alias("item_quantity"),
        (F.upper(F.col("customer_state")) == F.upper(F.col("seller_state")))
            .alias("is_same_state"),
    )
