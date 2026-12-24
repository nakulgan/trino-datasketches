---
title: Home
layout: home
nav_order: 1
---

# Trino DataSketches Plugin
{: .fs-9 }

Apache DataSketches probabilistic data structures as Trino SQL functions.
{: .fs-6 .fw-300 }

[Get Started](/trino-datasketches/getting-started){: .btn .btn-primary .fs-5 .mb-4 .mb-md-0 .mr-2 }
[View on GitHub](https://github.com/nakulgan/trino-datasketches){: .btn .fs-5 .mb-4 .mb-md-0 }

---

## Overview

This plugin provides **80 SQL functions** across **9 sketch families** for Trino 484, enabling approximate computations on massive datasets:

| Sketch Family | Use Case |
|:---|:---|
| [HLL](functions/hll) | Cardinality estimation (count distinct) |
| [Theta](functions/theta) | Cardinality with set operations (union, intersect, exclude) |
| [CPC](functions/cpc) | Compact cardinality estimation |
| [KLL](functions/kll) | Quantile approximation (percentiles, ranks, CDF, PMF) |
| [REQ](functions/req) | Very accurate extreme percentiles (p99.9 and beyond) |
| [Quantiles](functions/quantiles) | Classic quantile approximation (DoublesSketch) |
| [Frequencies](functions/frequencies) | Frequent items / heavy hitters |
| [Tuple ArrayOfDoubles](functions/tuple-doubles) | Cardinality with associated numeric values |
| [Tuple DoubleSummary](functions/tuple-summary) | Cardinality with summary statistics |

## Why Sketches?

Probabilistic data structures (sketches) let you compute approximate answers to queries like "count distinct" or "what's the 99th percentile" in a single pass over the data, using a fraction of the memory that exact computation requires. They are:

- **Mergeable** &mdash; pre-aggregate sketches, then combine them for any time range or dimension
- **Fast** &mdash; single pass, no sorting, and only small sketches are shuffled between workers
- **Compact** &mdash; an HLL sketch of 10 billion values fits in about 2 KB
- **Accurate** &mdash; typical error is 1-2% with the default settings

## Compatibility

| Component | Version |
|:---|:---|
| Trino | 484 |
| datasketches-java | 9.1.0 |
| Java | 25+ |
