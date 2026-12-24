# -*- coding: utf-8 -*-
"""
===============================================================================
dim_order_status.py | Gold dimension: order lifecycle status
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per order status (the 8 statuses of the Olist dataset).
Conveys the order lifecycle stage, a reporting sort order, and the two
outcome flags used by delivery/cancellation KPIs (is_delivered,
is_canceled_or_unavailable).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F, types as T


@dp.materialized_view(
    name=cfg.gold_table("dim_order_status"),
    comment=(
        "Order status dimension: the 8 Olist order statuses with lifecycle "
        "stage, reporting sort order, and outcome flags (is_delivered, "
        "is_canceled_or_unavailable). Natural key: order_status."
    ),
)
def dim_order_status():
    schema = T.StructType([
        T.StructField("order_status", T.StringType()),
        T.StructField("lifecycle_stage", T.StringType()),
        T.StructField("sort_order", T.IntegerType()),
    ])
    rows = [
        ("created", "Pre-fulfillment", 1),
        ("approved", "Pre-fulfillment", 2),
        ("invoiced", "In progress", 3),
        ("processing", "In progress", 4),
        ("shipped", "In progress", 5),
        ("delivered", "Completed", 6),
        ("canceled", "Terminated", 7),
        ("unavailable", "Terminated", 8),
    ]
    return (
        spark.createDataFrame(rows, schema)
        .select(
            gh.sk("order_status").alias("order_status_key"),
            "order_status",
            "lifecycle_stage",
            "sort_order",
            (F.col("order_status") == "delivered").alias("is_delivered"),
            F.col("order_status").isin("canceled", "unavailable")
                .alias("is_canceled_or_unavailable"),
        )
    )
