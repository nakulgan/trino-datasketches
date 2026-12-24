---
title: Tuple DoubleSummary
layout: default
parent: Function Reference
nav_order: 9
---

# Tuple DoubleSummary Sketch Functions
{: .no_toc }

DoubleSummary sketches provide cardinality estimation with a single summary double value per key. Values are summed on key collisions. Supports percentile queries on the summary values.
{: .fs-5 }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Aggregation Functions

### ds_tuple_summary_sketch

Builds a DoubleSummary sketch. Duplicate keys have their values summed.

```
ds_tuple_summary_sketch(key, value) -> varbinary
ds_tuple_summary_sketch(key, value, nominalEntries) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `key` | `VARCHAR` or `BIGINT` | Key to sketch |
| `value` | `DOUBLE` | Summary value (summed on collision) |
| `nominalEntries` | `INTEGER` | Nominal entries (default 4096), from 16 to 67,108,864. Rounded up to a power of 2. Higher = more accurate and larger |

### ds_tuple_summary_union

Computes the union of multiple DoubleSummary sketches.

```
ds_tuple_summary_union(sketch) -> varbinary
ds_tuple_summary_union(sketch, nominalEntries) -> varbinary
```

The default is 4096. Pass the value the sketches were built with if it is larger, otherwise the result loses precision.

---

## Scalar Functions

### ds_tuple_summary_estimate

Returns the cardinality estimate (number of distinct keys).

```
ds_tuple_summary_estimate(sketch) -> double
```

### ds_tuple_summary_percentile

Returns the percentile of summary values across all retained entries.

```
ds_tuple_summary_percentile(sketch, percentile) -> double
```

| Parameter | Type | Description |
|:---|:---|:---|
| `sketch` | `VARBINARY` | DoubleSummary sketch |
| `percentile` | `DOUBLE` | Percentile (0.0 to 100.0) |

**Example:**

```sql
-- Median total spend per user
SELECT ds_tuple_summary_percentile(
    ds_tuple_summary_sketch(user_id, amount), 50.0
) AS median_spend
FROM orders;
```

### ds_tuple_summary_intersection

Keeps the keys that are in both sketches and adds up their values.

```
ds_tuple_summary_intersection(sketch1, sketch2) -> varbinary
```

### ds_tuple_summary_exclude

Keeps the keys of `sketchA` that are not in `sketchB`, with their values. Returns `sketchA` if `sketchB` is `NULL`.

```
ds_tuple_summary_exclude(sketchA, sketchB) -> varbinary
```

### ds_tuple_summary_stringify

```
ds_tuple_summary_stringify(sketch) -> varchar
```

---

## DoubleSummary vs ArrayOfDoubles

| Property | DoubleSummary | ArrayOfDoubles |
|:---|:---|:---|
| Value columns | 1 | 1 |
| Percentile query | Yes | Via `to_quantiles_sketch` |
| T-test | No | Yes |
| Means/Variances | No | Yes |
| Simplicity | Simpler | More powerful |

Use DoubleSummary for simple "one value per key" scenarios where you want direct percentile access. Use ArrayOfDoubles when you need statistical comparisons.
