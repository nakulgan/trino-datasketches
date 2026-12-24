---
title: Getting Started
layout: default
nav_order: 2
---

# Getting Started
{: .no_toc }

## Table of contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

## Build

```bash
mvn clean package -DskipTests
```

This produces a fat jar at `target/trino-datasketches-plugin.jar` (~3.5 MB) containing the plugin and all its dependencies.

## Install

Copy the plugin jar into a new directory under your Trino plugin path:

```bash
mkdir -p /usr/lib/trino/plugin/datasketches-functions
cp target/trino-datasketches-plugin.jar /usr/lib/trino/plugin/datasketches-functions/
```

{: .warning }
**Use a folder of its own.** Trino 480 and later ship a built-in plugin in `plugin/datasketches`. Copying this jar there mixes the two and makes queries fail with `NoSuchMethodError`. If you installed an earlier version in that folder, move it when you upgrade Trino.

The two work side by side. The built-in one only merges and estimates existing Theta sketches, and both read the same Theta format.

Restart Trino. All `ds_*` functions are available immediately &mdash; no catalog configuration needed.

## Docker Quick Start

```bash
# Build the plugin
mvn clean package -DskipTests

# Start Trino with the plugin mounted
docker run -d --name trino \
  -v $(pwd)/target/trino-datasketches-plugin.jar:/usr/lib/trino/plugin/datasketches-functions/trino-datasketches-plugin.jar \
  -p 8080:8080 \
  trinodb/trino:484
```

Connect with the Trino CLI:

```bash
trino --server localhost:8080
```

Verify the plugin is loaded:

```sql
SHOW FUNCTIONS LIKE 'ds\_%' ESCAPE '\';
```

## Your First Sketch

```sql
-- Generate some synthetic data
WITH data AS (
    SELECT CAST('user_' || CAST(x AS VARCHAR) AS VARCHAR) AS user_id
    FROM UNNEST(sequence(1, 10000)) AS t(x)
)
-- Build an HLL sketch and estimate cardinality
SELECT ds_hll_estimate(ds_hll_sketch(user_id)) AS approx_count
FROM data;
```

```
 approx_count
--------------
    10099.1
```

## How Sketches Work in SQL

The typical workflow is:

1. **Build** a sketch from raw data using an aggregation function (`ds_hll_sketch`, `ds_kll_sketch`, etc.)
2. **Store** the sketch as a `VARBINARY` column in a table
3. **Query** the sketch using scalar functions (`ds_hll_estimate`, `ds_kll_quantile`, etc.)
4. **Merge** sketches from different partitions using union functions (`ds_hll_union`, `ds_kll_union`, etc.)

```sql
-- Step 1 & 2: Pre-aggregate into a sketch table
CREATE TABLE daily_sketches AS
SELECT event_date,
       ds_hll_sketch(user_id)  AS user_sketch,
       ds_kll_sketch(latency)  AS latency_sketch
FROM events
GROUP BY event_date;

-- Step 3: Query a single day
SELECT ds_hll_estimate(user_sketch)          AS users,
       ds_kll_quantile(latency_sketch, 0.99) AS p99
FROM daily_sketches
WHERE event_date = DATE '2024-01-15';

-- Step 4: Merge across a week
SELECT ds_hll_estimate(ds_hll_union(user_sketch)) AS weekly_users,
       ds_kll_quantile(ds_kll_union(latency_sketch), 0.99) AS weekly_p99
FROM daily_sketches
WHERE event_date BETWEEN DATE '2024-01-08' AND DATE '2024-01-14';
```

{: .note }
Sketches are serialized as `VARBINARY`. You can store them in any Trino connector that supports `VARBINARY` columns (Hive, Iceberg, Delta Lake, Memory, etc.).

## Running Tests

```bash
# Unit tests
mvn test

# Docker integration tests (requires Docker)
mvn verify
```

## Good to Know

- **Empty strings are ignored** by the HLL, Theta, CPC and Tuple sketches, so distinct counts can be one lower than `COUNT(DISTINCT x)`.
- **Merging Theta and Tuple sketches defaults to 4096 nominal entries.** If you built sketches with more, pass the same value to `ds_theta_union(sketch, nominalEntries)` or `ds_theta_merge(a, b, nominalEntries)`, or precision drops to the default. The Tuple `union` and `merge` functions take the same argument.
- `BIGINT` input to quantile sketches is converted to `DOUBLE`, so values beyond 2^53 lose precision.
- **Build sketches you want to combine from the same type.** The same ID hashed as `BIGINT`, `DOUBLE` and `VARCHAR` gives three different items, so an overlap between them is 0 and a union counts them separately, without any error. Cast to a common type first.
- **Other input types need a cast.** For example, `CAST(d AS VARCHAR)` for `DATE`, `UUID` or `CHAR`.
- **`union` and `intersect` are aggregations over rows; `merge`, `intersection` and `exclude` take two sketches.** To merge two KLL, REQ, Quantiles, Frequency or Tuple DoubleSummary sketches, use the `union` aggregation.
