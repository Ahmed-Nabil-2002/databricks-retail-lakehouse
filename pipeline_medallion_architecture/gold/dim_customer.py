# -*- coding: utf-8 -*-
"""
===============================================================================
dim_customer.py | Gold dimension: customer (SCD Type 2)
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Business entity: customer_unique_id (the person). silver_customers carries
ONE order-level address record per order (customer_id), so a person's address
history is reconstructed from their orders.

SCD Type 2 rules implemented:
  * A new version starts when zip_code_prefix OR customer_state changes
    between a person's consecutive orders (ordered by purchase timestamp,
    then order_id as deterministic tie-break).
  * City spelling variations alone NEVER trigger a new version; the city
    stored per version is the city of the version's first order.
  * A -> B -> A produces three versions.
  * valid_from_ts = purchase timestamp of the version's first order;
    valid_to_ts (exclusive) = valid_from_ts of the next version; the current
    version stays open until the far-future bound.
  * Exactly one is_current version per person; no overlaps, no gaps.

Keys:
  * customer_key        - surrogate key of the ADDRESS VERSION (changes per
                           version; NEVER count people with it).
  * customer_durable_key- stable surrogate key of the PERSON (use for unique
                           customer counts, cohorts, repeat analysis).
  * customer_unique_id   - natural business identifier.

Type 1 attributes (person-level, snapshot at build): first purchase date /
cohort / state, lifetime orders, purchase occasions, customer_type.

Facts point to the version valid at purchase time:
  valid_from_ts <= purchase_timestamp < valid_to_ts.
(Edge case: two orders of the same person at the exact same second with a
zip/state change between them - the range join resolves to the newer version;
documented, does not break uniqueness of the match.)

Future incremental loads: when new orders arrive, apply a MERGE that (a)
inserts brand-new persons, (b) closes the current version (valid_to_ts = new
version's valid_from_ts, is_current = false) and inserts a new version when
an address change is detected, and (c) updates the Type 1 person attributes.
The current build is a deterministic full recompute - keys are stable across
rebuilds because they are xxhash64-based.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")
gh = importlib.import_module("03_configuration.gold_helpers")

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window


@dp.materialized_view(
    name=cfg.gold_table("dim_customer"),
    comment=(
        "Customer dimension with SCD Type 2 on address (zip prefix + state). "
        "customer_key identifies an address version; customer_durable_key "
        "identifies the person (use it for unique-customer counts). Exactly one "
        "is_current version per person; validity ranges are contiguous and "
        "non-overlapping. Facts join the version valid at purchase time."
    ),
)
def dim_customer():
    orders = spark.read.table(cfg.silver_table("silver_orders")).select(
        "order_id", "customer_id", "order_purchase_timestamp"
    )
    customers = spark.read.table(cfg.silver_table("silver_customers")).select(
        "customer_id", "customer_unique_id",
        "customer_zip_code_prefix", "customer_city", "customer_state",
    )

    # One address event per order.
    events = orders.join(customers, on="customer_id").select(
        "customer_unique_id", "order_id", "order_purchase_timestamp",
        "customer_zip_code_prefix", "customer_city", "customer_state",
    )

    w_event = Window.partitionBy("customer_unique_id").orderBy(
        "order_purchase_timestamp", "order_id"
    )
    starts = (
        events
        .withColumn("prev_zip", F.lag("customer_zip_code_prefix").over(w_event))
        .withColumn("prev_state", F.lag("customer_state").over(w_event))
        .withColumn(
            "starts_new_version",
            F.col("prev_zip").isNull()
            | (F.col("customer_zip_code_prefix") != F.col("prev_zip"))
            | (F.col("customer_state") != F.col("prev_state")),
        )
        .withColumn(
            "version_number",
            F.sum(F.col("starts_new_version").cast("int")).over(w_event),
        )
    )

    # One row per (person, version): zip/state are constant within a version;
    # the city is the version's first-order city (spelling stays as delivered).
    versions = starts.groupBy("customer_unique_id", "version_number").agg(
        F.min("order_purchase_timestamp").alias("valid_from_ts"),
        F.max("customer_zip_code_prefix").alias("zip_code_prefix"),
        F.max("customer_state").alias("customer_state"),
        F.min_by(
            "customer_city",
            F.struct("order_purchase_timestamp", "order_id"),
        ).alias("customer_city"),
    )

    # Type 1 person-level attributes (snapshot at build time).
    persons = events.groupBy("customer_unique_id").agg(
        F.min("order_purchase_timestamp").alias("first_purchase_ts"),
        F.min_by(
            "customer_state", F.struct("order_purchase_timestamp", "order_id")
        ).alias("first_order_state"),
        F.count(F.lit(1)).alias("lifetime_orders"),
        F.countDistinct(F.to_date("order_purchase_timestamp"))
            .alias("purchase_occasions"),
    )

    w_version = Window.partitionBy("customer_unique_id").orderBy("version_number")
    enriched = (
        versions
        .withColumn("next_valid_from", F.lead("valid_from_ts").over(w_version))
        .join(persons, on="customer_unique_id")
    )

    return enriched.select(
        gh.sk("customer_unique_id", "version_number").alias("customer_key"),
        gh.sk("customer_unique_id").alias("customer_durable_key"),
        "customer_unique_id",
        "zip_code_prefix",
        "customer_city",
        "customer_state",
        gh.region(F.col("customer_state")).alias("customer_region"),
        gh.sk("zip_code_prefix").alias("customer_geography_key"),
        "version_number",
        "valid_from_ts",
        F.coalesce(F.col("next_valid_from"), gh.far_future()).alias("valid_to_ts"),
        F.col("next_valid_from").isNull().alias("is_current"),
        (F.col("version_number") > 1).alias("has_moved"),
        F.col("first_purchase_ts").cast("date").alias("first_purchase_date"),
        F.date_format("first_purchase_ts", "yyyy-MM").alias("first_purchase_cohort"),
        "first_order_state",
        "lifetime_orders",
        "purchase_occasions",
        F.when(F.col("lifetime_orders") > 1, F.lit("repeat"))
        .otherwise(F.lit("single"))
        .alias("customer_type"),
    )
