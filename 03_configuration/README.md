# 03_configuration - Centralized Configuration & Shared Modules

`project_config.py` is the **Single Source of Truth** for the project:

| Section | Contents |
|---|---|
| Unity Catalog | Catalog name, schema names, `bronze_table()` / `silver_table()` / `gold_table()` helpers |
| Raw files storage | `RAW_FILES_ROOT` volume path, per-table folder names, `source_folder()` helper |
| Sources | The nine files: folder, file name, format, reader options, description, expected rows |
| Reference values | Timestamp format, order statuses, payment types, zip pattern (5 digits) |
| Column renames | Known misspelled source columns (lenght -> length) |
| Silver naming | `SILVER_TABLES`, `QUARANTINE_SUFFIX`, `quarantine_table()`, DQ governance table names |
| DQ_RULES | critical / warning / info rules for every silver table |
| PK_COLUMNS | Primary (or composite) key per silver table |
| FK_RELATIONSHIPS | Foreign-key relationships checked by the DQ layer |

`pipeline_helpers.py` holds the **generic reusable logic** shared by the
Bronze and Silver source files: null-safe casting expressions (timestamp,
int, decimal), zip-prefix normalization, lineage columns, the Auto Loader
stream builder (per-folder), and the quarantine builder.

## Import Mechanism (SDP runtime compatible)

The `03_configuration` folder starts with a digit, so it cannot be imported
with a regular `import` statement. Every pipeline source file and notebook
imports these modules through importlib, which works in the SDP pipeline
runtime because SDP puts the pipeline root (the `olist_ecommerce_analytics`
folder) on `sys.path` automatically:

```python
import importlib
cfg = importlib.import_module("03_configuration.project_config")
h = importlib.import_module("03_configuration.pipeline_helpers")
```

In interactive notebooks, add the project root to `sys.path` first (see the
bootstrap cell in `00_setup/00_project_setup.ipynb`). No hardcoded absolute
paths exist inside the pipeline source files, which keeps the project
portable between environments.

## Change Guide

* Add a new source file -> add an entry in `SOURCES` + a bronze table + a
  silver source file (+ DQ rules if needed).
* Change a DQ rule -> edit `DQ_RULES` only; it drives both the expectations
  and the quarantine logic everywhere.
* Change the raw-files location -> edit `RAW_FILES_ROOT` only.
