# -*- coding: utf-8 -*-
"""
===============================================================================
fact_order_payment.py | Gold fact: payment transaction fact
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per payment line (order_id + payment_sequential).
Expected rows: one per Silver payment record (~104k).

The ONLY home for payment-value analysis (payment-value KPIs, installment
patterns, payment mix). Payment value must be summed here - NEVER from
fact_order.payment_total, which is already a per-order aggregate and cannot
be re-summed without double counting.

Degenerate identifiers: order_id, payment_sequential.
Unknown handling: the source value 'not_defined' maps to the -1 Unknown
payment member. payment_share_of_order = payment_value / sum(payment_value)
of the order (1.0 for single-payment orders).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("fact_order_payment"),
    comment=(
        "Payment transaction fact, one row per (order_id, payment_sequential). "
        "The home of payment-value analysis; installment patterns come from "
        "this grain (installments vary across lines of one order). "
        "'not_defined' payment type resolves to the -1 Unknown member."
    ),
)
def fact_order_payment():
    payments = spark.read.table(cfg.silver_table("silver_order_payments"))
    orders = spark.read.table(cfg.silver_table("silver_orders")).select(
        "order_id", "customer_id", "order_purchase_timestamp"
    )
    customers = spark.read.table(cfg.silver_table("silver_customers")).select(
        "customer_id", "customer_unique_id"
    )

    dim_type = spark.read.table(cfg.gold_table("dim_payment_type")).select(
        "payment_type", "payment_type_key"
    )
    dim_customer = spark.read.table(cfg.gold_table("dim_customer")).select(
        "customer_unique_id", "valid_from_ts", "valid_to_ts", "customer_key"
    )

    order_total = payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("order_payment_total")
    )

    base = (
        payments
        .join(orders, on="order_id")
        .join(customers, on="customer_id")
        .join(order_total, on="order_id")
        .join(dim_type, on="payment_type", how="left")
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

    return with_version.select(
        "order_id",
        "payment_sequential",
        F.coalesce(F.col("payment_type_key"), F.lit(cfg.UNKNOWN_KEY))
            .alias("payment_type_key"),
        F.coalesce(dim_customer["customer_key"], F.lit(cfg.UNKNOWN_KEY))
            .alias("customer_key"),
        F.coalesce(gh.date_key("order_purchase_timestamp"), F.lit(cfg.NOT_APPLICABLE_KEY))
            .alias("purchase_date_key"),
        F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
        F.col("payment_installments").alias("payment_installments"),
        (F.col("payment_sequential") == 1).alias("is_primary_payment"),
        (
            F.col("payment_value")
            / F.when(F.col("order_payment_total") > 0, F.col("order_payment_total"))
        ).cast("decimal(6,4)").alias("payment_share_of_order"),
    )
