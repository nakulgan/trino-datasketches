---
title: REQ Sketch
layout: default
parent: Function Reference
nav_order: 5
---

# REQ Sketch Functions
{: .no_toc }

REQ (relative error quantiles) sketches provide percentiles like [KLL](kll), but get more accurate towards one end of the distribution. Use them for extreme percentiles such as p99.9 and p99.99.
{: .fs-5 }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Aggregation Functions

### ds_req_sketch

Builds a REQ sketch from numeric values.

```
ds_req_sketch(value) -> varbinary
ds_req_sketch(value, k) -> varbinary
ds_req_sketch(value, k, highRankAccuracy) -> varbinary
```

| Parameter | Type | Description |
|:---|:---|:---|
| `value` | `DOUBLE` | Numeric values. `REAL`, `DECIMAL` and integer types are converted |
| `k` | `INTEGER` | Accuracy parameter (default 12). Must be even, from 4 to 1024. Higher = more accurate and larger |
| `highRankAccuracy` | `BOOLEAN` | `true` (default) is most accurate near the maximum, `false` near the minimum |

{: .warning }
Values are stored as 32-bit floats, with about 7 significant digits. Whole numbers above 16,777,216 are rounded. Use [KLL](kll) if you need values back at full `DOUBLE` precision.

### ds_req_union

Computes the union of multiple REQ sketches. All of them must have the same `highRankAccuracy` setting.

```
ds_req_union(sketch) -> varbinary
```

---

## Scalar Functions

These work like their `ds_kll_*` counterparts. See [KLL](kll) for details.

```
ds_req_quantile(sketch, rank) -> double
ds_req_quantiles(sketch, ranks) -> array(double)
ds_req_rank(sketch, value) -> double
ds_req_cdf(sketch, splitPoints) -> array(double)
ds_req_pmf(sketch, splitPoints) -> array(double)
ds_req_n(sketch) -> bigint
ds_req_k(sketch) -> integer
ds_req_stringify(sketch) -> varchar
```

**Example:**

```sql
SELECT ds_req_quantiles(ds_req_sketch(response_ms), ARRAY[0.99, 0.999, 0.9999])
FROM requests;
```

---

## REQ vs KLL

Measured rank error (two standard deviations over 30 runs) for one million values, with high rank accuracy:

| Sketch | Size | p50 | p99 | p99.9 |
|:---|:---|:---|:---|:---|
| REQ, k = 12 (default) | ~8 KB | 1.3% | 0.02% | 0.0015% |
| REQ, k = 24 | ~14 KB | 0.5% | 0.013% | 0.0007% |
| REQ, k = 50 | ~24 KB | 0.3% | 0.007% | 0.0006% |
| KLL, k = 200 (default) | ~5 KB | 0.5% | 0.5% | 0.4% |

Use KLL for the median and general percentiles, and REQ when the tail is what matters.
