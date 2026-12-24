# -*- coding: utf-8 -*-
"""
===============================================================================
silver_dq_fk_integrity.py | DQ governance: referential integrity check
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Informational data-quality check (does not reject anything):

silver_dq_fk_integrity counts orphan foreign-key rows per declared
relationship (child rows with no matching parent). Known Olist findings,
such as product categories missing from the translation table, are
EXPECTED here - they should be monitored, not fail the pipeline.

Sources: the published silver tables (batch reads) - all names and
relationships come from the centralized project_config.py.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=cfg.silver_table(cfg.FK_INTEGRITY_TABLE),
    comment=(
        "Informational DQ check: orphan foreign-key counts per declared "
        "relationship (child rows with no matching parent). Known Olist "
        "findings such as product categories missing from the translation "
        "table are expected here and should be monitored, not fail the pipeline."
    ),
)
def silver_dq_fk_integrity():
    frames = []
    for rel in cfg.FK_RELATIONSHIPS:
        child_col, parent_col = rel["child_col"], rel["parent_col"]

        child_keys = (
            spark.read.table(cfg.silver_table(rel["child"]))
            .where(f"{child_col} IS NOT NULL")
            .select(child_col)
        )
        parent_keys = (
            spark.read.table(cfg.silver_table(rel["parent"]))
            .select(parent_col)
            .withColumnRenamed(parent_col, child_col)
        )

        orphan_count = (
            child_keys.join(parent_keys, on=child_col, how="left_anti")
            .agg(F.count("*").alias("orphan_count"))
        )

        frames.append(
            orphan_count.select(
                F.lit(f"{rel['child']}.{child_col} -> {rel['parent']}.{parent_col}").alias(
                    "relationship"
                ),
                F.col("orphan_count"),
            )
        )

    result = frames[0]
    for extra in frames[1:]:
        result = result.unionByName(extra)
    return result
