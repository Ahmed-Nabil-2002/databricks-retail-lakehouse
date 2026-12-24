# Gold Layer - RESERVED / OUT OF SCOPE

> **This layer is intentionally disabled. There is no implementation here.**

## Why it is empty

* The business questions and the dimensional model are **not yet approved** -
  they must be defined before any Gold design work starts.
* Explicit decision by the project owner: work stops at the Silver layer
  until the model is approved.

## Explicitly not allowed at this stage

* Fact / dimension tables
* Star or galaxy schema
* Metric views
* Dashboards or KPIs
* Any business-level aggregation

## What exists here

This `README.md` only - documenting that the folder is reserved and ready
for future additions. The `olist_ecommerce_catalog.gold` schema exists in
Unity Catalog and contains no tables.

## When the model is approved (next phase)

The infrastructure is ready for extension: Gold source files (one per table,
following the same SDP pattern) will read from the published silver tables,
and the DQ governance tables will provide the evidence that supports the
dimensional modeling decisions (review duplication, FK gaps, missing
categories, etc.).
