# Trino DataSketches Plugin

A [Trino](https://trino.io/) plugin that exposes [Apache DataSketches](https://datasketches.apache.org/) probabilistic data structures as SQL functions. Provides 65 SQL functions across 8 sketch families for cardinality estimation, quantile approximation, frequency estimation, set operations, and more.

**Trino 479** | **datasketches-java 9.0.0** | **Java 21+**

## Sketch Families

| Family | Use Case | Aggregation Functions | Scalar Functions |
|---|---|---|---|
| **HLL** | Cardinality estimation | `ds_hll_sketch`, `ds_hll_union` | `ds_hll_estimate`, `ds_hll_estimate_bounds`, `ds_hll_merge`, `ds_hll_stringify` |
| **Theta** | Cardinality + set operations | `ds_theta_sketch`, `ds_theta_union`, `ds_theta_intersect` | `ds_theta_estimate`, `ds_theta_estimate_bounds`, `ds_theta_merge`, `ds_theta_intersection`, `ds_theta_exclude`, `ds_theta_similarity`, `ds_theta_stringify` |
| **CPC** | Cardinality estimation (compact) | `ds_cpc_sketch`, `ds_cpc_union` | `ds_cpc_estimate`, `ds_cpc_estimate_bounds`, `ds_cpc_merge`, `ds_cpc_stringify` |
| **KLL** | Quantile approximation | `ds_kll_sketch`, `ds_kll_union` | `ds_kll_quantile`, `ds_kll_quantiles`, `ds_kll_rank`, `ds_kll_cdf`, `ds_kll_pmf`, `ds_kll_n`, `ds_kll_k`, `ds_kll_stringify` |
| **Quantiles** | Classic quantile approximation | `ds_quantiles_sketch`, `ds_quantiles_union` | `ds_quantiles_quantile`, `ds_quantiles_quantiles`, `ds_quantiles_rank`, `ds_quantiles_cdf`, `ds_quantiles_pmf`, `ds_quantiles_n`, `ds_quantiles_k`, `ds_quantiles_stringify` |
| **Frequencies** | Frequent items / heavy hitters | `ds_freq_sketch`, `ds_freq_union` | `ds_freq_estimate`, `ds_freq_lower_bound`, `ds_freq_upper_bound`, `ds_freq_frequent_items`, `ds_freq_stringify` |
| **Tuple (ArrayOfDoubles)** | Cardinality + associated values | `ds_tuple_doubles_sketch`, `ds_tuple_doubles_union` | `ds_tuple_doubles_estimate`, `ds_tuple_doubles_estimate_bounds`, `ds_tuple_doubles_retained`, `ds_tuple_doubles_means`, `ds_tuple_doubles_variances`, `ds_tuple_doubles_ttest`, `ds_tuple_doubles_merge`, `ds_tuple_doubles_to_quantiles_sketch`, `ds_tuple_doubles_stringify` |
| **Tuple (DoubleSummary)** | Cardinality + summary value | `ds_tuple_summary_sketch`, `ds_tuple_summary_union` | `ds_tuple_summary_estimate`, `ds_tuple_summary_percentile`, `ds_tuple_summary_stringify` |

## Quick Start

### Build

```bash
mvn clean package -DskipTests
```

This produces a fat jar at `target/trino-datasketches-plugin.jar`.

### Install

Copy the plugin jar into your Trino installation:

```bash
mkdir -p /usr/lib/trino/plugin/datasketches
cp target/trino-datasketches-plugin.jar /usr/lib/trino/plugin/datasketches/
```

Restart Trino. The `ds_*` functions will be available immediately.

### Docker

```bash
docker run -d --name trino \
  -v $(pwd)/target/trino-datasketches-plugin.jar:/usr/lib/trino/plugin/datasketches/trino-datasketches-plugin.jar \
  -p 8080:8080 \
  trinodb/trino:479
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

-- CDF: what fraction of requests are under 100ms?
SELECT ds_kll_rank(ds_kll_sketch(response_ms), 100.0) AS fraction_under_100ms
FROM requests;
```

### Set Operations (Theta)

```sql
-- Jaccard similarity between two user sets
SELECT ds_theta_similarity(
    (SELECT ds_theta_sketch(user_id) FROM page_a_visits),
    (SELECT ds_theta_sketch(user_id) FROM page_b_visits)
);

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
SELECT ds_freq_frequent_items(ds_freq_sketch(search_term), 'NO_FALSE_POSITIVES')
FROM searches;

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
| Frequencies | `VARCHAR` |
| Tuple (both) | Key: `VARCHAR` or `BIGINT`, Value: `DOUBLE` |

### Optional Parameters

| Function | Parameter | Default | Description |
|---|---|---|---|
| `ds_hll_sketch` | `lgK` | 12 | Log2 of sketch size (4-21) |
| `ds_cpc_sketch` | `lgK` | 11 | Log2 of sketch size |
| `ds_theta_sketch` | `nominalEntries` | 4096 | Nominal number of entries |
| `ds_kll_sketch` | `k` | 200 | Accuracy parameter |
| `ds_quantiles_sketch` | `k` | 128 | Accuracy parameter |
| `ds_freq_sketch` | `maxMapSize` | 64 | Maximum map size |

## Testing

### Unit Tests

```bash
mvn test
```

### Docker Integration Tests

Requires Docker running locally.

```bash
mvn package -DskipTests
mvn failsafe:integration-test failsafe:verify
```

The integration test suite (174 tests) starts a real Trino 479 container via Testcontainers, loads the plugin, generates synthetic data, and validates all 65 SQL functions end-to-end.

## Known Limitations

- **GROUP BY with sketch aggregations is broken** in Trino 479 due to a bytecode generation issue in Trino's `StateCompiler`. Aggregations work correctly without `GROUP BY` (single-group mode). The workaround is to build sketches in separate queries and union them. See `GroupedAccumulatorTests` for details.

## License

Apache License 2.0
