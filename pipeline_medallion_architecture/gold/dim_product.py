# -*- coding: utf-8 -*-
"""
===============================================================================
dim_product.py | Gold dimension: product
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per product (natural key: product_id).

Category handling: category_key points to dim_category. Products with no
category, or whose Portuguese category has no English translation (13 source
categories), resolve to the Unknown member (-1) - documented limitation.

Attributes: physical weight/dimensions with volume, analytic weight and size
bands, photo count, listing text lengths, and a has_listing_attributes
quality flag (category + weight + all dimensions present).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def _weight_band(col):
    return (
        F.when((col.isNull()) | (col <= 0), F.lit("unknown"))
        .when(col < 500, F.lit("very light (<0.5 kg)"))
        .when(col < 2000, F.lit("light (0.5-2 kg)"))
        .when(col < 5000, F.lit("medium (2-5 kg)"))
        .when(col < 15000, F.lit("heavy (5-15 kg)"))
        .otherwise(F.lit("very heavy (>=15 kg)"))
    )


def _size_band(col):
    return (
        F.when(col.isNull(), F.lit("unknown"))
        .when(col < 1000, F.lit("xs (<1k cm3)"))
        .when(col < 5000, F.lit("s (1-5k cm3)"))
        .when(col < 15000, F.lit("m (5-15k cm3)"))
        .when(col < 40000, F.lit("l (15-40k cm3)"))
        .otherwise(F.lit("xl (>=40k cm3)"))
    )


@dp.materialized_view(
    name=cfg.gold_table("dim_product"),
    comment=(
        "Product dimension, one row per product_id. category_key links to "
        "dim_category (Unknown -1 when the category is missing or the 13 "
        "untranslated source categories). Carries weight/dimensions/volume with "
        "analytic bands and the has_listing_attributes completeness flag."
    ),
)
def dim_product():
    products = spark.read.table(cfg.silver_table("silver_products"))
    translation = spark.read.table(cfg.silver_table("silver_category_translation"))\
        .select("product_category_name", "product_category_name_english")

    joined = products.join(
        translation, on="product_category_name", how="left"
    )

    w = F.col("product_weight_g")
    vol = (
        F.when(
            F.col("product_length_cm").isNotNull()
            & F.col("product_height_cm").isNotNull()
            & F.col("product_width_cm").isNotNull(),
            F.col("product_length_cm") * F.col("product_height_cm")
            * F.col("product_width_cm"),
        )
    )
    has_listing = (
        joined.product_category_name.isNotNull()
        & (w > 0)
        & vol.isNotNull()
    )

    return joined.select(
        gh.sk("product_id").alias("product_key"),
        F.col("product_id"),
        F.when(
            joined["product_category_name_english"].isNotNull(),
            gh.sk(products["product_category_name"]),
        )
        .otherwise(F.lit(cfg.UNKNOWN_KEY))
        .alias("category_key"),
        F.when(
            joined["product_category_name_english"].isNotNull(),
            gh.label(joined["product_category_name_english"]),
        )
        .otherwise(F.lit("Unknown"))
        .alias("category_label"),
        w.alias("weight_g"),
        F.col("product_length_cm").alias("length_cm"),
        F.col("product_height_cm").alias("height_cm"),
        F.col("product_width_cm").alias("width_cm"),
        vol.alias("volume_cm3"),
        _weight_band(w).alias("weight_band"),
        _size_band(vol).alias("size_band"),
        F.col("product_photos_qty").alias("photos_qty"),
        F.col("product_name_length"),
        F.col("product_description_length"),
        has_listing.alias("has_listing_attributes"),
    )
