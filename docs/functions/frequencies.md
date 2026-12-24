---
title: Frequencies Sketch
layout: default
parent: Function Reference
nav_order: 7
---

# Frequent Items Sketch Functions
{: .no_toc }

Frequency sketches identify heavy hitters &mdash; items that appear frequently in a data stream. They estimate item frequencies and can enumerate the most frequent items.
{: .fs-5 }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Aggregation Functions

### ds_freq_sketch

Builds a frequency sketch from string values.

```
ds_freq_sketch(value) -> varbinary
ds_freq_sketch(value, maxMapSize) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `value` | `VARCHAR` | String values to track |
| `maxMapSize` | `INTEGER` | Maximum internal map size (default 64). Must be a power of 2. Tracks up to 75% of this many items |

### ds_freq_sketch_weighted

Builds a frequency sketch that adds up a weight per item instead of counting rows. Use it to rank items by an amount, such as advertisers by spend.

```
ds_freq_sketch_weighted(value, weight) -> varbinary
ds_freq_sketch_weighted(value, weight, maxMapSize) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `value` | `VARCHAR` | String values to track |
| `weight` | `BIGINT` | Whole number to add, zero or more. For decimal amounts, convert first, for example to cents |
| `maxMapSize` | `INTEGER` | Same as for `ds_freq_sketch` |

The result works with all the other `ds_freq_*` functions. Estimates and bounds are then sums of weights. Do not merge weighted and unweighted sketches, because the result mixes sums and counts.

**Example:**

```sql
SELECT item AS user_id, estimate / 100e0 AS revenue
FROM (
    SELECT ds_freq_sketch_weighted(CAST(user_id AS VARCHAR), CAST(revenue * 100 AS BIGINT), 1024) AS sketch
    FROM orders
)
CROSS JOIN UNNEST(ds_freq_frequent_items(sketch, 'NO_FALSE_POSITIVES'));
```

### ds_freq_union

Computes the union of multiple frequency sketches. The result has the map size of the largest input.

```
ds_freq_union(sketch) -> varbinary
```

---

## Scalar Functions

### ds_freq_estimate

Returns the estimated frequency of a specific item.

```
ds_freq_estimate(sketch, item) -> bigint
```

**Example:**

```sql
SELECT ds_freq_estimate(ds_freq_sketch(search_term), 'trino') AS trino_count
FROM searches;
```

### ds_freq_lower_bound

Returns the lower bound on the frequency of an item.

```
ds_freq_lower_bound(sketch, item) -> bigint
```

### ds_freq_upper_bound

Returns the upper bound on the frequency of an item.

```
ds_freq_upper_bound(sketch, item) -> bigint
```

{: .tip }
The true frequency is always between `ds_freq_lower_bound` and `ds_freq_upper_bound`. Use lower bound when false positives are costly; use upper bound when false negatives are costly.

### ds_freq_frequent_items

Returns the frequent items, most frequent first.

```
ds_freq_frequent_items(sketch, errorType)
    -> array(row(item varchar, estimate bigint, lower_bound bigint, upper_bound bigint))
```

| Parameter | Type | Description |
|:---|:---|:---|
| `sketch` | `VARBINARY` | Frequency sketch |
| `errorType` | `VARCHAR` | `'NO_FALSE_POSITIVES'` or `'NO_FALSE_NEGATIVES'` |

- `NO_FALSE_POSITIVES`: every returned item is truly frequent (may miss some)
- `NO_FALSE_NEGATIVES`: every truly frequent item is returned (may include extras)

The result is empty if no item stands out, for example when all items are about equally frequent and there are more of them than the sketch can track. A larger `maxMapSize` tracks more items.

**Example:**

```sql
SELECT item, estimate, lower_bound, upper_bound
FROM (SELECT ds_freq_sketch(search_term) AS sketch FROM searches)
CROSS JOIN UNNEST(ds_freq_frequent_items(sketch, 'NO_FALSE_POSITIVES'));
```

```
 item  | estimate | lower_bound | upper_bound
-------+----------+-------------+-------------
 trino |    15234 |       15200 |       15234
```

For JSON, use `json_format(CAST(ds_freq_frequent_items(...) AS JSON))`.

### ds_freq_stringify

```
ds_freq_stringify(sketch) -> varchar
```

---

## When to Use Frequency Sketches

- **Top-K queries**: find the most popular products, search terms, or error codes
- **Anomaly detection**: track item frequencies over time, flag items with unusual spikes
- **Data quality**: identify duplicate or over-represented values in a dataset
