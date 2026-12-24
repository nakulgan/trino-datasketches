---
title: Function Reference
layout: default
nav_order: 3
has_children: true
---

# Function Reference

The plugin provides **80 SQL functions** organized into 9 sketch families. Each family has:

- **Aggregation functions** that build sketches from raw data (`ds_*_sketch`) or merge existing sketches (`ds_*_union`)
- **Scalar functions** that query sketches (estimate, quantile, merge, stringify, etc.)

All sketches are represented as `VARBINARY` in SQL.

## Quick Lookup

| I want to... | Function |
|:---|:---|
| Count distinct values | `ds_hll_sketch` + `ds_hll_estimate` |
| Count distinct with set operations | `ds_theta_sketch` + `ds_theta_estimate` / `ds_theta_intersection` / `ds_theta_exclude` |
| Compute percentiles | `ds_kll_sketch` + `ds_kll_quantile` |
| Compute extreme percentiles (p99.9 and beyond) | `ds_req_sketch` + `ds_req_quantile` |
| Find the rank of a value | `ds_kll_sketch` + `ds_kll_rank` |
| Find frequent items | `ds_freq_sketch` + `ds_freq_frequent_items` |
| Rank items by an amount | `ds_freq_sketch_weighted` + `ds_freq_frequent_items` |
| Sum a value over overlapping keys | `ds_tuple_doubles_sketch` + `ds_tuple_doubles_intersection` |
| Compare two distributions (A/B test) | `ds_tuple_doubles_sketch` + `ds_tuple_doubles_ttest` |
| Compute Jaccard similarity | `ds_theta_sketch` + `ds_theta_similarity` |
| Merge pre-aggregated sketches | `ds_*_union` (aggregation) or `ds_*_merge` (pairwise; HLL, Theta, CPC and Tuple ArrayOfDoubles) |

## Conventions

- **NULL sketch arguments** to scalar functions return `NULL`
- **NULL input values** in aggregation functions are silently skipped
- **Corrupt sketches, sketches of another family and out-of-range parameters** fail the query with an `Invalid sketch or argument` error
- **Estimates with bounds** are returned as `ROW(estimate, lower_bound, upper_bound)`, so you can write `ds_hll_estimate_bounds(sketch, 2).lower_bound`
- **`union` and `intersect`** aggregate over rows; **`merge`, `intersection` and `exclude`** take two sketches
- All sketches support a `ds_*_stringify` function that returns a human-readable summary
- Accuracy parameters (`lgK`, `k`, `nominalEntries`) trade memory for precision &mdash; higher values = more accurate but larger sketches
