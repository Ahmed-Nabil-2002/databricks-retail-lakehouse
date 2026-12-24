# -*- coding: utf-8 -*-
"""
===============================================================================
gold_helpers.py | Shared, reusable Gold-layer helper functions
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Generic building blocks shared by the Gold (dimensional model) source files.
This module defines NO pipeline datasets (no decorators) and contains only
reusable logic; table-specific transformation logic lives in each
pipeline_medallion_architecture/gold/<table>.py source file (one table = one
file, same rule as Silver).

Import contract (the pipeline root is on sys.path):

    import importlib
    gh = importlib.import_module("03_configuration.gold_helpers")

Key policies implemented here:
  * Surrogate keys are deterministic BIGINTs: xxhash64 over the '|'-joined
    natural-key parts. The same natural key always produces the same surrogate
    key, so keys are stable across full rebuilds and never shift when the
    dataset grows. Reserved members -1 (Unknown) and -2 (Not Applicable) can
    never collide with generated keys (xxhash64 returns non-negative values).
  * Date keys are YYYYMMDD integers (e.g. 20170815), matching dim_date.
  * Region / state-name lookups come from the centralized STATE maps in
    project_config (single source of truth).
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")

from pyspark.sql import functions as F


def _as_col(col):
    """Accept a column name (str) or a Column expression."""
    return F.col(col) if isinstance(col, str) else col


def sk(*parts):
    """
    Deterministic BIGINT surrogate key from one or more natural-key parts.

    Each part may be a column name or a Column expression; NULL parts are
    coalesced to empty strings so that distinct key combinations never fold
    into the same hash string.
    """
    cols = [F.coalesce(_as_col(p), F.lit("")) for p in parts]
    return F.xxhash64(F.concat_ws("|", *cols))


def date_key(col):
    """YYYYMMDD integer date key from a date/timestamp column (NULL-safe)."""
    return F.date_format(_as_col(col), "yyyyMMdd").cast("int")


def far_future():
    """Exclusive validity bound of the current SCD Type 2 version."""
    return F.lit(cfg.SCD_FAR_FUTURE).cast("timestamp")


def _lookup(mapping_dict, col):
    """Map a column through a Python dict via a Spark map literal."""
    m = F.create_map(
        [F.lit(x) for kv in mapping_dict.items() for x in kv]
    )
    return F.element_at(m, _as_col(col))


def region(col):
    """Brazilian region ('North', 'Southeast', ...) from a 2-letter state code."""
    return _lookup(cfg.STATE_REGION, col)


def state_name(col):
    """Full Brazilian state name from a 2-letter state code."""
    return _lookup(cfg.STATE_NAME, col)


MONTH_NAMES = {
    1: "January", 2: "February", 3: "March", 4: "April",
    5: "May", 6: "June", 7: "July", 8: "August",
    9: "September", 10: "October", 11: "November", 12: "December",
}


def month_name(col):
    """English month name from a date/timestamp column (locale-independent)."""
    return _lookup(MONTH_NAMES, F.month(_as_col(col)))


def label(col):
    """Business-friendly label: trimmed, title-cased, underscores as spaces."""
    c = F.lower(_as_col(col))
    return F.initcap(F.regexp_replace(c, "[_]+", " "))
