# -*- coding: utf-8 -*-
"""
===============================================================================
dim_geography.py | Gold dimension: zip-code-prefix geography
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Grain: one row per zip-code prefix (natural key: the 5-char zip prefix),
plus the Unknown member (geography_key = -1).

Coverage: the zip universe is the UNION of geolocation, customer, and seller
zip prefixes, so every customer/seller geography key computed in the facts
(= xxhash64 of the zip prefix) always has a dimension row by construction.

Coordinates: the centroid (average latitude/longitude) of all distinct
geolocation coordinate points of the prefix; has_coordinates = false when the
prefix has no geolocation points (city/state then come from the
customer/seller records only).

City and state: the most frequent values across ALL three sources (ties
broken alphabetically for determinism) - this resolves the known spelling
variations in the Olist city names.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window


def _zip_universe():
    """Every (zip, city, state) observation from all three sources."""
    geo = spark.read.table(cfg.silver_table("silver_geolocation")).select(
        F.col("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        F.col("geolocation_city").alias("city"),
        F.col("geolocation_state").alias("state"),
    )
    cust = spark.read.table(cfg.silver_table("silver_customers")).select(
        F.col("customer_zip_code_prefix").alias("zip_code_prefix"),
        F.col("customer_city").alias("city"),
        F.col("customer_state").alias("state"),
    )
    sellers = spark.read.table(cfg.silver_table("silver_sellers")).select(
        F.col("seller_zip_code_prefix").alias("zip_code_prefix"),
        F.col("seller_city").alias("city"),
        F.col("seller_state").alias("state"),
    )
    rows = geo.unionByName(cust).unionByName(sellers).where(
        "zip_code_prefix IS NOT NULL"
    )
    return rows


def _mode_value(value_col):
    """Most frequent value per zip; ties broken alphabetically (deterministic)."""
    rows = _zip_universe().select("zip_code_prefix", F.col(value_col).alias("value"))\
        .where("value IS NOT NULL")
    freq = rows.groupBy("zip_code_prefix", "value").agg(F.count(F.lit(1)).alias("n"))
    w = Window.partitionBy("zip_code_prefix").orderBy(F.desc("n"), F.asc("value"))
    return (
        freq.withColumn("rn", F.row_number().over(w)).where(F.col("rn") == 1)
        .select(
            F.col("zip_code_prefix"),
            F.col("value").alias(f"mode_{value_col}"),
        )
    )


@dp.materialized_view(
    name=cfg.gold_table("dim_geography"),
    comment=(
        "Geography dimension, one row per zip-code prefix (natural key: zip). "
        "City/state are the most frequent values across geolocation, customer "
        "and seller records; latitude/longitude are the centroid of all "
        "geolocation points of the prefix (has_coordinates = false when none). "
        "Unknown member: geography_key = -1."
    ),
)
def dim_geography():
    geo = spark.read.table(cfg.silver_table("silver_geolocation"))
    centroid = geo.groupBy(
        F.col("geolocation_zip_code_prefix").alias("zip_code_prefix")
    ).agg(
        F.avg("geolocation_lat").alias("latitude"),
        F.avg("geolocation_lng").alias("longitude"),
        F.count(F.lit(1)).alias("coordinate_points"),
    )

    zips = _zip_universe().select("zip_code_prefix").distinct()

    base = (
        zips
        .join(_mode_value("city"), on="zip_code_prefix", how="left")
        .join(_mode_value("state"), on="zip_code_prefix", how="left")
        .join(centroid, on="zip_code_prefix", how="left")
    )

    known = base.select(
        gh.sk("zip_code_prefix").alias("geography_key"),
        "zip_code_prefix",
        F.col("mode_city").alias("city"),
        F.col("mode_state").alias("state_code"),
        gh.state_name(F.col("mode_state")).alias("state_name"),
        gh.region(F.col("mode_state")).alias("region"),
        F.round(F.col("latitude"), 6).alias("latitude"),
        F.round(F.col("longitude"), 6).alias("longitude"),
        F.col("latitude").isNotNull().alias("has_coordinates"),
        F.coalesce(F.col("coordinate_points"), F.lit(0)).alias("coordinate_points"),
    )

    unknown = spark.range(1).select(
        F.lit(cfg.UNKNOWN_KEY).alias("geography_key"),
        F.lit(None).cast("string").alias("zip_code_prefix"),
        F.lit(None).cast("string").alias("city"),
        F.lit(None).cast("string").alias("state_code"),
        F.lit(None).cast("string").alias("state_name"),
        F.lit(None).cast("string").alias("region"),
        F.lit(None).cast("double").alias("latitude"),
        F.lit(None).cast("double").alias("longitude"),
        F.lit(False).alias("has_coordinates"),
        F.lit(0).alias("coordinate_points"),
    )

    return known.unionByName(unknown)
