---
title: Tuple ArrayOfDoubles
layout: default
parent: Function Reference
nav_order: 8
---

# Tuple ArrayOfDoubles Sketch Functions
{: .no_toc }

ArrayOfDoubles sketches combine cardinality estimation with associated numeric values. Each key has a double value that is summed on duplicate keys. This enables computing means, variances, and t-tests over sketch data.
{: .fs-5 }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Aggregation Functions

### ds_tuple_doubles_sketch

Builds a tuple sketch from key-value pairs. Duplicate keys have their values summed.

```
ds_tuple_doubles_sketch(key, value) -> varbinary
ds_tuple_doubles_sketch(key, value, nominalEntries) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `key` | `VARCHAR` or `BIGINT` | Key to sketch |
| `value` | `DOUBLE` | Associated numeric value |
| `nominalEntries` | `INTEGER` | Nominal entries (default 4096), from 16 to 67,108,864. Rounded up to a power of 2. Higher = more accurate and larger |

### ds_tuple_doubles_union

Computes the union of multiple tuple sketches.

```
ds_tuple_doubles_union(sketch) -> varbinary
ds_tuple_doubles_union(sketch, nominalEntries) -> varbinary
```

The default is 4096. Pass the value the sketches were built with if it is larger, otherwise the result loses precision.

---

## Scalar Functions

### ds_tuple_doubles_estimate

Returns the cardinality estimate (number of distinct keys).

```
ds_tuple_doubles_estimate(sketch) -> double
```

### ds_tuple_doubles_estimate_bounds

Returns estimate with error bounds.

```
ds_tuple_doubles_estimate_bounds(sketch, numStdDevs)
    -> row(estimate double, lower_bound double, upper_bound double)
```

`numStdDevs` is the number of standard deviations (1, 2, or 3).

### ds_tuple_doubles_retained

Returns the number of retained entries in the sketch.

```
ds_tuple_doubles_retained(sketch) -> integer
```

### ds_tuple_doubles_means

Computes the mean of each value column across all retained entries. Returns `NULL` for an empty sketch.

```
ds_tuple_doubles_means(sketch) -> array(double)
```

**Example:**

```sql
-- Average revenue per user
SELECT ds_tuple_doubles_means(ds_tuple_doubles_sketch(user_id, revenue))
FROM orders;
-- Returns: [42.50]  (average revenue across all users)
```

### ds_tuple_doubles_variances

Computes the sample variance (n - 1) of each value column. Returns `NULL` for an empty sketch.

```
ds_tuple_doubles_variances(sketch) -> array(double)
```

### ds_tuple_doubles_ttest

Performs a t-test comparing two tuple sketches, returning p-values for each value column. Returns `NULL` if either sketch has fewer than 2 entries, and a `NULL` element where neither sketch has any variance.

```
ds_tuple_doubles_ttest(sketch1, sketch2) -> array(double)
```

**Example:**

```sql
-- A/B test: is the difference in revenue per user significant?
SELECT ds_tuple_doubles_ttest(
    (SELECT ds_tuple_doubles_sketch(user_id, revenue) FROM orders WHERE variant = 'control'),
    (SELECT ds_tuple_doubles_sketch(user_id, revenue) FROM orders WHERE variant = 'treatment')
);
-- Returns: [0.003]  (p-value < 0.05, significant difference)
```

### ds_tuple_doubles_merge

Pairwise union of two tuple sketches.

```
ds_tuple_doubles_merge(sketch1, sketch2) -> varbinary
ds_tuple_doubles_merge(sketch1, sketch2, nominalEntries) -> varbinary
```

### ds_tuple_doubles_intersection

Keeps the keys that are in both sketches and adds up their values.

```
ds_tuple_doubles_intersection(sketch1, sketch2) -> varbinary
```

### ds_tuple_doubles_exclude

Keeps the keys of `sketchA` that are not in `sketchB`, with their values. Returns `sketchA` if `sketchB` is `NULL`.

```
ds_tuple_doubles_exclude(sketchA, sketchB) -> varbinary
```

**Example:**

```sql
-- Users in both groups, and what they spent in the two groups together
SELECT ds_tuple_doubles_estimate(shared) AS users,
       ds_tuple_doubles_estimate(shared) * ds_tuple_doubles_means(shared)[1] AS revenue
FROM (
    SELECT ds_tuple_doubles_intersection(
        ds_tuple_doubles_sketch(user_id, revenue) FILTER (WHERE region = 'US'),
        ds_tuple_doubles_sketch(user_id, revenue) FILTER (WHERE region = 'EU')
    ) AS shared
    FROM orders
);
```

{: .tip }
To keep only the values from sketch `a`, exclude twice: `ds_tuple_doubles_exclude(a, ds_tuple_doubles_exclude(a, b))` returns the keys in both, with the values from `a`.

### ds_tuple_doubles_to_quantiles_sketch

Extracts a value column from the tuple sketch and converts it to a KLL quantiles sketch.

```
ds_tuple_doubles_to_quantiles_sketch(sketch, columnIndex) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `sketch` | `VARBINARY` | Tuple sketch |
| `columnIndex` | `INTEGER` | 0-based column index. Always 0 for sketches built by `ds_tuple_doubles_sketch` |

**Example:**

```sql
-- Get the median revenue per user from a tuple sketch
SELECT ds_kll_quantile(
    ds_tuple_doubles_to_quantiles_sketch(
        ds_tuple_doubles_sketch(user_id, revenue), 0),
    0.5
) AS median_revenue
FROM orders;
```

### ds_tuple_doubles_stringify

```
ds_tuple_doubles_stringify(sketch) -> varchar
```

---

## Use Cases

- **A/B testing**: compare metric distributions between experiment groups using `ds_tuple_doubles_ttest`
- **Per-user metrics**: track revenue, session count, or engagement per user
- **Anomaly detection**: compare means/variances across time periods
