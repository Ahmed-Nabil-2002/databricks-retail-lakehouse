# -*- coding: utf-8 -*-
"""
===============================================================================
dim_payment_type.py | Gold dimension: payment instrument type
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per payment type, plus the Unknown member (-1).

Unknown handling: the source value 'not_defined' (3 payments in the dataset)
is mapped to the -1 Unknown member by the facts - it conveys no usable
payment-instrument information.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F, types as T


@dp.materialized_view(
    name=cfg.gold_table("dim_payment_type"),
    comment=(
        "Payment type dimension: credit card, boleto (bank slip), voucher, "
        "debit card, plus the Unknown member (-1). The source value "
        "'not_defined' resolves to Unknown in the facts. allows_installments "
        "is true only for credit card."
    ),
)
def dim_payment_type():
    schema = T.StructType([
        T.StructField("payment_type", T.StringType()),
        T.StructField("payment_type_label", T.StringType()),
        T.StructField("allows_installments", T.BooleanType()),
    ])
    rows = [
        ("credit_card", "Credit Card", True),
        ("boleto", "Boleto (Bank Slip)", False),
        ("voucher", "Voucher", False),
        ("debit_card", "Debit Card", False),
    ]
    known = (
        spark.createDataFrame(rows, schema)
        .select(
            gh.sk("payment_type").alias("payment_type_key"),
            "payment_type",
            "payment_type_label",
            "allows_installments",
        )
    )
    unknown = spark.range(1).select(
        F.lit(cfg.UNKNOWN_KEY).alias("payment_type_key"),
        F.lit("unknown").alias("payment_type"),
        F.lit("Unknown").alias("payment_type_label"),
        F.lit(False).alias("allows_installments"),
    )
    return known.unionByName(unknown)
