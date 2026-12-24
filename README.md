# Trino DataSketches Plugin

[![CI](https://github.com/nakulgan/trino-datasketches/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nakulgan/trino-datasketches/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Trino](https://img.shields.io/badge/Trino-484-dd00a1.svg)](https://trino.io/)
[![Docs](https://img.shields.io/badge/docs-website-informational.svg)](https://nakulgan.github.io/trino-datasketches/)

A [Trino](https://trino.io/) plugin that exposes [Apache DataSketches](https://datasketches.apache.org/) probabilistic data structures as SQL functions. Provides 80 SQL functions across 9 sketch families for cardinality estimation, quantile approximation, frequency estimation, set operations, and more.

| Trino | datasketches-java | Java |
|---|---|---|
| 484 (also works on 479) | 9.1.0 | 25+ |

## Sketch Families

| Family | Use Case | Aggregation Functions | Scalar Functions |
|---|---|---|---|
| **HLL** | Cardinality estimation | `ds_hll_sketch`, `ds_hll_union` | `ds_hll_estimate`, `ds_hll_estimate_bounds`, `ds_hll_merge`, `ds_hll_stringify` |
| **Theta** | Cardinality + set operations | `ds_theta_sketch`, `ds_theta_union`, `ds_theta_intersect` | `ds_theta_estimate`, `ds_theta_estimate_bounds`, `ds_theta_merge`, `ds_theta_intersection`, `ds_theta_exclude`, `ds_theta_similarity`, `ds_theta_stringify` |
| **CPC** | Cardinality estimation (compact) | `ds_cpc_sketch`, `ds_cpc_union` | `ds_cpc_estimate`, `ds_cpc_estimate_bounds`, `ds_cpc_merge`, `ds_cpc_stringify` |
| **KLL** | Quantile approximation | `ds_kll_sketch`, `ds_kll_union` | `ds_kll_quantile`, `ds_kll_quantiles`, `ds_kll_rank`, `ds_kll_cdf`, `ds_kll_pmf`, `ds_kll_n`, `ds_kll_k`, `ds_kll_stringify` |
| **REQ** | Extreme percentiles (p99.9 and beyond) | `ds_req_sketch`, `ds_req_union` | `ds_req_quantile`, `ds_req_quantiles`, `ds_req_rank`, `ds_req_cdf`, `ds_req_pmf`, `ds_req_n`, `ds_req_k`, `ds_req_stringify` |
| **Quantiles** | Classic quantile approximation | `ds_quantiles_sketch`, `ds_quantiles_union` | `ds_quantiles_quantile`, `ds_quantiles_quantiles`, `ds_quantiles_rank`, `ds_quantiles_cdf`, `ds_quantiles_pmf`, `ds_quantiles_n`, `ds_quantiles_k`, `ds_quantiles_stringify` |
| **Frequencies** | Frequent items / heavy hitters | `ds_freq_sketch`, `ds_freq_sketch_weighted`, `ds_freq_union` | `ds_freq_estimate`, `ds_freq_lower_bound`, `ds_freq_upper_bound`, `ds_freq_frequent_items`, `ds_freq_stringify` |
| **Tuple (ArrayOfDoubles)** | Cardinality + associated values | `ds_tuple_doubles_sketch`, `ds_tuple_doubles_union` | `ds_tuple_doubles_estimate`, `ds_tuple_doubles_estimate_bounds`, `ds_tuple_doubles_retained`, `ds_tuple_doubles_means`, `ds_tuple_doubles_variances`, `ds_tuple_doubles_ttest`, `ds_tuple_doubles_merge`, `ds_tuple_doubles_intersection`, `ds_tuple_doubles_exclude`, `ds_tuple_doubles_to_quantiles_sketch`, `ds_tuple_doubles_stringify` |
| **Tuple (DoubleSummary)** | Cardinality + summary value | `ds_tuple_summary_sketch`, `ds_tuple_summary_union` | `ds_tuple_summary_estimate`, `ds_tuple_summary_percentile`, `ds_tuple_summary_intersection`, `ds_tuple_summary_exclude`, `ds_tuple_summary_stringify` |

## Quick Start

### Build

```bash
mvn clean package -DskipTests
```

This produces a fat jar at `target/trino-datasketches-plugin.jar`.

### Install

Copy the plugin jar into your Trino installation:

```bash
mkdir -p /usr/lib/trino/plugin/datasketches-functions
cp target/trino-datasketches-plugin.jar /usr/lib/trino/plugin/datasketches-functions/
```

**Use a folder of its own.** Trino 480 and later ship a built-in plugin in `plugin/datasketches`. Copying this jar there mixes the two and makes queries fail with `NoSuchMethodError`. If you installed an earlier version in that folder, move it when you upgrade Trino.

The two work side by side. The built-in one only merges and estimates existing Theta sketches, and both read the same Theta format.

Restart Trino. The `ds_*` functions will be available immediately.

### Docker

```bash
docker run -d --name trino \
  -v $(pwd)/target/trino-datasketches-plugin.jar:/usr/lib/trino/plugin/datasketches-functions/trino-datasketches-plugin.jar \
  -p 8080:8080 \
  trinodb/trino:484
```

## Usage Examples

### Cardinality Estimation (HLL)

```sql
-- Count distinct users per region
SELECT region,
       ds_hll_estimate(ds_hll_sketch(user_id)) AS approx_users
FROM events
GROUP BY region;

-- Pre-aggregate sketches for fast rollups
CREATE TABLE daily_sketches AS
SELECT event_date,
       ds_hll_sketch(user_id) AS user_sketch
FROM events
GROUP BY event_date;

-- Query across date ranges without re-scanning raw data
SELECT ds_hll_estimate(ds_hll_union(user_sketch)) AS weekly_users
FROM daily_sketches
WHERE event_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-07';
```

### Quantile Approximation (KLL)

```sql
-- Compute percentiles of response times
SELECT ds_kll_quantile(ds_kll_sketch(response_ms), 0.5)  AS p50,
       ds_kll_quantile(ds_kll_sketch(response_ms), 0.95) AS p95,
       ds_kll_quantile(ds_kll_sketch(response_ms), 0.99) AS p99
FROM requests;

-- CDF: what fraction of requests are at most 100ms?
SELECT ds_kll_rank(ds_kll_sketch(response_ms), 100.0) AS fraction_up_to_100ms
FROM requests;
```

### Set Operations (Theta)

```sql
-- Jaccard similarity between two user sets
SELECT ds_theta_similarity(
    (SELECT ds_theta_sketch(user_id) FROM page_a_visits),
    (SELECT ds_theta_sketch(user_id) FROM page_b_visits)
).estimate AS similarity;

-- Users who visited A but not B
SELECT ds_theta_estimate(
    ds_theta_exclude(
        (SELECT ds_theta_sketch(user_id) FROM page_a_visits),
        (SELECT ds_theta_sketch(user_id) FROM page_b_visits)
    )
) AS unique_to_a;
```

### Frequent Items

```sql
-- Find the most common search terms
SELECT item, estimate
FROM (SELECT ds_freq_sketch(search_term) AS sketch FROM searches)
CROSS JOIN UNNEST(ds_freq_frequent_items(sketch, 'NO_FALSE_POSITIVES'));

-- Estimate frequency of a specific term
SELECT ds_freq_estimate(ds_freq_sketch(search_term), 'trino datasketches')
FROM searches;
```

### A/B Test Analysis (Tuple Sketches)

```sql
-- Compare metric distributions between experiment groups
SELECT ds_tuple_doubles_ttest(
    (SELECT ds_tuple_doubles_sketch(user_id, revenue) FROM orders WHERE experiment_group = 'control'),
    (SELECT ds_tuple_doubles_sketch(user_id, revenue) FROM orders WHERE experiment_group = 'treatment')
) AS p_values;
```

## Function Reference

All sketch functions accept `VARBINARY` sketch arguments (the serialized sketch) and return either scalar values or `VARBINARY` (for sketch-producing functions).

### Input Types

| Function Family | Key/Value Input Types |
|---|---|
| HLL, Theta, CPC | `VARCHAR`, `BIGINT`, `DOUBLE` |
| KLL, Quantiles | `DOUBLE`, `REAL`, `BIGINT` |
| REQ | `DOUBLE` (stored as `REAL`) |
| Frequencies | `VARCHAR`, plus a `BIGINT` weight for `ds_freq_sketch_weighted` |
| Tuple (both) | Key: `VARCHAR` or `BIGINT`, Value: `DOUBLE` |

### Optional Parameters

| Function | Parameter | Default | Description |
|---|---|---|---|
| `ds_hll_sketch` | `lgK` | 12 | Log2 of sketch size (4-21) |
| `ds_cpc_sketch` | `lgK` | 11 | Log2 of sketch size (4-26) |
| `ds_hll_union`, `ds_cpc_union` | `lgK` | 12, 11 | Minimum log2 size of the result |
| `ds_theta_sketch` | `nominalEntries` | 4096 | Nominal number of entries, a power of 2 |
| `ds_theta_union`, `ds_theta_merge` | `nominalEntries` | 4096 | Nominal entries of the result |
| `ds_kll_sketch` | `k` | 200 | Accuracy parameter |
| `ds_req_sketch` | `k` | 12 | Accuracy parameter, even, 4-1024 |
| `ds_req_sketch` | `highRankAccuracy` | true | Most accurate near the maximum (`true`) or minimum (`false`) |
| `ds_tuple_*_sketch`, `ds_tuple_*_union`, `ds_tuple_doubles_merge` | `nominalEntries` | 4096 | Nominal number of entries, rounded up to a power of 2 |
| `ds_quantiles_sketch` | `k` | 128 | Accuracy parameter |
| `ds_freq_sketch`, `ds_freq_sketch_weighted` | `maxMapSize` | 64 | Maximum map size, a power of 2 |

## Testing

### Unit Tests

```bash
mvn test
```

### Docker Integration Tests

Requires Docker running locally.

```bash
mvn verify
```

The integration test suite starts a real Trino container (the version set in `pom.xml`) via Testcontainers, loads the plugin, generates synthetic data, and validates all 80 SQL functions end-to-end.

## Releasing

One-time setup: sign in to [central.sonatype.com](https://central.sonatype.com/) with GitHub to get the `io.github.nakulgan` namespace, publish a GPG public key to `keyserver.ubuntu.com`, and add these repository secrets: `CENTRAL_USERNAME` and `CENTRAL_PASSWORD` (a Central user token), `GPG_PRIVATE_KEY` and `GPG_PASSPHRASE`.

For each release:

1. Set a version without `-SNAPSHOT` in `pom.xml` and merge it.
2. Push a matching tag, for example `v1.0.0`. The workflow tests, signs and uploads the release.
3. Check it under Deployments on central.sonatype.com and select **Publish**. A published version can never be changed or removed.

## Good to Know

- **Empty strings are ignored** by the HLL, Theta, CPC and Tuple sketches, so distinct counts can be one lower than `COUNT(DISTINCT x)`.
- **Merging Theta and Tuple sketches defaults to 4096 nominal entries.** If you built sketches with more, pass the same value to `ds_theta_union(sketch, nominalEntries)` or `ds_theta_merge(a, b, nominalEntries)`, or precision drops to the default The Tuple `union` and `merge` functions take the same argument.
- `BIGINT` input to quantile sketches is converted to `DOUBLE`, so values beyond 2^53 lose precision.
- **Build sketches you want to combine from the same type.** The same ID hashed as `BIGINT`, `DOUBLE` and `VARCHAR` gives three different items, so an overlap between them is 0 and a union counts them separately, without any error. Cast to a common type first.
- **Other input types need a cast.** For example, `CAST(d AS VARCHAR)` for `DATE`, `UUID` or `CHAR`.
- **`union` and `intersect` are aggregations over rows; `merge`, `intersection` and `exclude` take two sketches.** To merge two KLL, REQ, Quantiles, Frequency or Tuple DoubleSummary sketches, use the `union` aggregation.

## License

[Apache License 2.0](LICENSE)

This is a community plugin. It is not affiliated with or endorsed by the Trino project or the Apache Software Foundation.
