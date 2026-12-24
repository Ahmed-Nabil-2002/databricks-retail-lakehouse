# -*- coding: utf-8 -*-
"""
===============================================================================
silver_geolocation.py | Silver table: cleansed geolocation
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Architectural principle: ONE Silver table = ONE Python source file.

Grain: one row per distinct coordinate point per zip prefix. No natural PK.
Source: bronze_geolocation (batch read).

Datasets defined in this file:
  * silver_geolocation            - cleansed table (critical DQ rules)
  * silver_geolocation_quarantine - rejected rows with reasons + full JSON

Business logic (preserved from the previous implementation):
  * ONLY exact duplicates are removed.
  * ALL distinct coordinates per zip prefix are kept - no arbitrary
    selection of a single coordinate.
  * Centroid computation and geographic standardization are deferred to
    the Gold phase (documented in the architecture notebook).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def transform(df):
    """Complete cleansing and standardization logic for geolocation."""
    return (
        df.select(
            h.zip5("geolocation_zip_code_prefix").alias("geolocation_zip_code_prefix"),
            F.col("geolocation_lat").cast("double").alias("geolocation_lat"),
            F.col("geolocation_lng").cast("double").alias("geolocation_lng"),
            h.trim_str("geolocation_city").alias("geolocation_city"),
            h.upper_state("geolocation_state").alias("geolocation_state"),
            *h.lineage_columns(df),
        )
        .dropDuplicates()
    )


@dp.materialized_view(
    name=cfg.silver_table("silver_geolocation"),
    comment=(
        "Cleansed geolocation: exact duplicates removed; ALL distinct "
        "coordinates per zip prefix kept (no arbitrary selection). Centroid "
        "computation and geographic standardization deferred to the Gold phase."
    ),
)
@dp.expect_all_or_drop(cfg.DQ_RULES["silver_geolocation"]["critical"])
@dp.expect_all(cfg.DQ_RULES["silver_geolocation"]["warning"])
def silver_geolocation():
    return transform(spark.read.table(cfg.bronze_table("bronze_geolocation")))


@dp.materialized_view(
    name=cfg.quarantine_table("silver_geolocation"),
    comment=(
        "Quarantine companion of silver_geolocation: records rejected by "
        "critical expectations (e.g. out-of-range coordinates), with violated "
        "rules and the full cleansed record as JSON. Bronze always keeps the raw row."
    ),
)
def silver_geolocation_quarantine():
    cleaned = transform(spark.read.table(cfg.bronze_table("bronze_geolocation")))
    return h.quarantine_violations(
        cleaned, cfg.DQ_RULES["silver_geolocation"]["critical"], "silver_geolocation"
    )
