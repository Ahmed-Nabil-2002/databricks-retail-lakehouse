# -*- coding: utf-8 -*-
"""
===============================================================================
pipeline_helpers.py | Shared, reusable pipeline helper functions
Olist E-commerce Analytics - Spark Declarative Pipeline (SDP)
===============================================================================
Generic building blocks shared by the Bronze and Silver source files. This
module defines NO pipeline datasets (no decorators) and contains only reusable
logic; table-specific transformation logic lives in each
pipeline_medallion_architecture/silver/silver_<entity>.py source file (one
table = one file).

Import contract (same as project_config - the pipeline root is on sys.path):

    import importlib
    h = importlib.import_module("03_configuration.pipeline_helpers")

Shared policies implemented here (used consistently by all silver tables):
  * Identifier columns are trimmed STRINGs.
  * Zip-code prefixes are normalized to 5-character strings (left-padded
    with zeros).
  * All type casting is null-safe: an invalid value becomes NULL, and the
    critical DQ rules reject it into quarantine - no row is ever lost
    silently.
  * Exact duplicates (fully identical rows) are removed.
  * Lineage columns (_source_file_path, _ingested_at) are preserved.
  * No SCD Type 2 and no grain changes on any table.
===============================================================================
"""

import importlib

cfg = importlib.import_module("03_configuration.project_config")

from pyspark.sql import DataFrame, SparkSession, functions as F


def _spark():
    """
    Return the active Spark session (lazy).

    SDP injects the `spark` session variable into the namespaces of the
    pipeline library modules (the decorated source files), but NOT into
    helper modules imported via importlib. Since Python resolves names
    lexically, a bare `spark` inside this module would raise NameError at
    pipeline runtime. Getting the active session lazily works identically
    in the SDP runtime and in interactive notebooks.
    """
    session = SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError("No active Spark session - run inside the SDP pipeline or a notebook.")
    return session


# ------------------------------------------------------------------------------
# Generic column expressions (used inside select() by every silver table)
# ------------------------------------------------------------------------------
def trim_str(col: str):
    """Trimmed STRING column."""
    return F.trim(F.col(col))


def to_timestamp(col: str):
    """Null-safe cast to TIMESTAMP using the raw-data timestamp format."""
    return F.to_timestamp(F.trim(F.col(col)), cfg.TIMESTAMP_FORMAT)


def to_int(col: str):
    """Null-safe cast to INT (invalid values become NULL; DQ rules handle them)."""
    return F.col(col).cast("int")


def to_decimal(col: str):
    """Null-safe cast to DECIMAL(12,2) for monetary amounts."""
    return F.col(col).cast("decimal(12,2)")


def zip5(col: str):
    """Zip-code prefix: trimmed and left-padded to exactly 5 characters."""
    return F.lpad(F.trim(F.col(col)), 5, "0")


def upper_state(col: str):
    """State code: trimmed and upper-cased (2-letter Brazilian state)."""
    return F.upper(F.trim(F.col(col)))


def lower_str(col: str):
    """Trimmed and lower-cased string (e.g. order status, payment type)."""
    return F.lower(F.trim(F.col(col)))


# ------------------------------------------------------------------------------
# Lineage columns
# ------------------------------------------------------------------------------
LINEAGE_COLUMNS = ["_source_file_path", "_ingested_at"]


def lineage_columns(df: DataFrame) -> list:
    """Return Column objects for the lineage columns present on the frame."""
    existing = set(df.columns)
    return [F.col(c) for c in LINEAGE_COLUMNS if c in existing]


# ------------------------------------------------------------------------------
# Bronze: Auto Loader stream builder (one stream per dedicated source folder)
# ------------------------------------------------------------------------------
def bronze_ingest(bronze_name: str) -> DataFrame:
    """
    Build the Auto Loader readStream for one bronze source.

    The stream reads ONLY from the source's dedicated folder inside the
    raw_files volume (per-table folder isolation). Ingestion metadata
    columns are added for full traceability back to the source file.

    Deliberate design decisions (validated against the data):
      * Parquet sources keep their embedded native schema.
      * CSV/JSON sources stay ALL-STRING (raw truth) - no type guessing.
      * Schema evolution mode addNewColumns: a new column pauses the stream
        once, gets added, and processing resumes from the same point.
      * A _rescued_data column captures any column/type mismatch instead of
        dropping the data.
      * Checkpoints and schema tracking are managed entirely by SDP - never
        set cloudFiles.schemaLocation or checkpoint locations manually.
    """
    spec = cfg.SOURCES[bronze_name]

    reader = (
        _spark().readStream.format("cloudFiles")
        .option("cloudFiles.format", spec["format"])
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    )

    for key, value in spec.get("reader_options", {}).items():
        reader = reader.option(key, value)

    return (
        # Dedicated per-table folder: the stream sees only its own file.
        reader.load(f"{cfg.RAW_FILES_ROOT}/{spec['folder']}")
        .select(
            F.col("*"),
            F.col("_metadata.file_path").alias("_source_file_path"),
            F.col("_metadata.file_name").alias("_source_file_name"),
            F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
            F.col("_metadata.file_size").alias("_source_file_size_bytes"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


# ------------------------------------------------------------------------------
# Silver: quarantine builder
# ------------------------------------------------------------------------------
def quarantine_violations(cleaned_df: DataFrame, critical_rules: dict, silver_name: str) -> DataFrame:
    """
    Return the rows of a cleansed silver frame that fail any critical DQ rule,
    captured with the violated rule names and the full record as JSON.

    Used by the per-table quarantine companion defined in each
    pipeline_medallion_architecture/silver/silver_<entity>.py source file,
    guaranteeing that rejected rows are captured with the exact same cleansing
    logic as the main table.
    """
    # Combined condition: ALL critical rules must pass for a row to be valid.
    all_critical = " AND ".join(f"({expr})" for expr in critical_rules.values())

    # Per-row description of every critical rule the row violated.
    violated_rules = F.concat_ws(
        ";",
        *[
            F.when(~F.expr(expr), F.lit(rule_name))
            for rule_name, expr in critical_rules.items()
        ],
    )

    return cleaned_df.where(f"NOT ({all_critical})").select(
        F.lit(silver_name).alias("silver_table"),
        violated_rules.alias("violated_rules"),
        F.to_json(F.struct("*")).alias("source_record_json"),
        F.current_timestamp().alias("quarantined_at"),
    )
