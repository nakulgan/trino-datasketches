---
title: HLL Sketch
layout: default
parent: Function Reference
nav_order: 1
---

# HLL Sketch Functions
{: .no_toc }

HyperLogLog (HLL) sketches provide fast, space-efficient cardinality estimation (count distinct). They are the most commonly used sketch type for approximate distinct counting.
{: .fs-5 }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Aggregation Functions

### ds_hll_sketch

Builds an HLL sketch from input values.

```
ds_hll_sketch(value) -> varbinary
ds_hll_sketch(value, lgK) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `value` | `VARCHAR`, `BIGINT`, or `DOUBLE` | Values to count |
| `lgK` | `INTEGER` | Log2 of sketch size (4-21, default 12). Higher = more accurate, larger sketch |

**Example:**

```sql
-- Basic usage
SELECT ds_hll_sketch(user_id) AS sketch FROM events;

-- With higher accuracy
SELECT ds_hll_sketch(user_id, 16) AS sketch FROM events;
```

### ds_hll_union

Computes the union of multiple HLL sketches (aggregation).

```
ds_hll_union(sketch) -> varbinary
ds_hll_union(sketch, lgK) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `sketch` | `VARBINARY` | HLL sketch to union |
| `lgK` | `INTEGER` | Minimum log2 size of the union (default 12). Cannot restore precision the inputs do not have |

**Example:**

```sql
-- Union daily sketches into a weekly estimate
SELECT ds_hll_estimate(ds_hll_union(user_sketch)) AS weekly_users
FROM daily_sketches
WHERE event_date BETWEEN DATE '2024-01-08' AND DATE '2024-01-14';
```

---

## Scalar Functions

### ds_hll_estimate

Returns the cardinality estimate from an HLL sketch.

```
ds_hll_estimate(sketch) -> double
```

**Example:**

```sql
SELECT ds_hll_estimate(ds_hll_sketch(user_id)) FROM events;
-- Returns: 9987.3
```

### ds_hll_estimate_bounds

Returns the estimate with upper and lower error bounds.

```
ds_hll_estimate_bounds(sketch, numStdDevs)
    -> row(estimate double, lower_bound double, upper_bound double)
```

| Parameter | Type | Description |
|:---|:---|:---|
| `sketch` | `VARBINARY` | HLL sketch |
| `numStdDevs` | `INTEGER` | Number of standard deviations (1, 2, or 3) |

**Example:**

```sql
SELECT ds_hll_estimate_bounds(ds_hll_sketch(user_id), 2) FROM events;
-- Returns: {estimate=9987.3, lower_bound=9669.9, upper_bound=10315.7}
```

### ds_hll_merge

Pairwise merge of two HLL sketches (scalar function, not aggregation).

```
ds_hll_merge(sketch1, sketch2) -> varbinary
```

Returns `NULL` if both inputs are `NULL`. Returns the non-null sketch if one input is `NULL`.

**Example:**

```sql
SELECT ds_hll_estimate(ds_hll_merge(
    (SELECT ds_hll_sketch(user_id) FROM events WHERE region = 'US'),
    (SELECT ds_hll_sketch(user_id) FROM events WHERE region = 'EU')
));
```

### ds_hll_stringify

Returns a human-readable string representation of the sketch.

```
ds_hll_stringify(sketch) -> varchar
```

**Example:**

```sql
SELECT ds_hll_stringify(ds_hll_sketch(user_id)) FROM events;
```

---

## Accuracy

Relative error of a merged sketch. A sketch built in a single pass is about 20% more accurate.

| lgK | Relative Error (68% confidence) | Maximum Size |
|:---|:---|:---|
| 10 | ~3.2% | ~0.5 KB |
| 12 (default) | ~1.6% | ~2 KB |
| 14 | ~0.8% | ~8 KB |
| 16 | ~0.4% | ~32 KB |
