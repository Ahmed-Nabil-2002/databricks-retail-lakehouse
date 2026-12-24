# -*- coding: utf-8 -*-
"""
===============================================================================
dim_category.py | Gold dimension: product category
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per translated product category (natural key:
product_category_name, the Portuguese source name), plus the Unknown member
(category_key = -1).

Unknown handling: products without a category and the 13 source categories
without an English translation both resolve to the -1 Unknown member in the
facts (documented data limitation - the Portuguese-only categories have no
official English label, so they are treated as Unknown rather than guessing).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.gold_table("dim_category"),
    comment=(
        "Product category dimension. Grain: one row per translated category "
        "(natural key product_category_name, Portuguese). category_label is the "
        "business-friendly English name. Unknown member (-1) absorbs products "
        "without category and the 13 untranslated source categories."
    ),
)
def dim_category():
    translation = spark.read.table(cfg.silver_table("silver_category_translation"))

    known = translation.select(
        gh.sk("product_category_name").alias("category_key"),
        F.col("product_category_name").alias("category_name_pt"),
        F.col("product_category_name_english").alias("category_name_en"),
        gh.label("product_category_name_english").alias("category_label"),
    )

    unknown = spark.range(1).select(
        F.lit(cfg.UNKNOWN_KEY).alias("category_key"),
        F.lit("Unknown").alias("category_name_pt"),
        F.lit("Unknown").alias("category_name_en"),
        F.lit("Unknown").alias("category_label"),
    )

    return known.unionByName(unknown)
