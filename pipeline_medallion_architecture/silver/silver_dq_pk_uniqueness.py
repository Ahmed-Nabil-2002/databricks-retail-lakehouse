# -*- coding: utf-8 -*-
"""
===============================================================================
silver_dq_pk_uniqueness.py | DQ governance: primary-key uniqueness check
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Informational data-quality check (does not reject anything):

silver_dq_pk_uniqueness lists any duplicated business key per silver table,
with the duplicated key value and its duplicate count. An empty result
means every declared PK is unique.

Notes:
  * Geolocation has no natural key (exact-duplicate removal suffices).
  * Reviews are keyed by (review_id, order_id), since review_id alone is
    known not to be unique in the Olist dataset.

Sources: the published silver tables (batch reads) - all names come from
the centralized project_config.py.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.silver_table(cfg.PK_UNIQUENESS_TABLE),
    comment=(
        "Informational DQ check: lists any duplicated business keys per silver "
        "table with their duplicate count. Empty result = all PKs unique. "
        "Note: reviews are keyed by (review_id, order_id) since review_id alone "
        "is known not to be unique."
    ),
)
def silver_dq_pk_uniqueness():
    frames = []
    for silver_name, pk_cols in cfg.PK_COLUMNS.items():
        if not pk_cols:
            # Geolocation has no natural key; exact-duplicate removal is enough.
            continue

        duplicates = (
            spark.read.table(cfg.silver_table(silver_name))
            .groupBy(*pk_cols)
            .agg(F.count("*").alias("duplicate_count"))
            .where("duplicate_count > 1")
            .select(
                F.lit(silver_name).alias("silver_table"),
                F.concat_ws(" | ", *[F.col(c).cast("string") for c in pk_cols]).alias("pk_value"),
                F.col("duplicate_count"),
            )
        )
        frames.append(duplicates)

    result = frames[0]
    for extra in frames[1:]:
        result = result.unionByName(extra)
    return result
