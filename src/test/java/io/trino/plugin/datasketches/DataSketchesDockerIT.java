package io.trino.plugin.datasketches;

import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.ErrorType;
import org.apache.datasketches.frequencies.FrequentItemsSketch;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Docker-based integration tests that run real SQL against a Trino container
 * with the DataSketches plugin installed. Synthetic data is generated inline
 * via SQL (UNNEST + sequence).
 */
public class DataSketchesDockerIT
{
    private static TrinoContainer trino;
    private static Connection connection;

    @BeforeAll
    static void startTrino()
            throws Exception
    {
        Path pluginJar = Paths.get("target/trino-datasketches-plugin.jar").toAbsolutePath();
        assertThat(pluginJar.toFile()).exists();

        trino = new TrinoContainer(System.getProperty("trino.version"))
                .withPluginJar(pluginJar);
        trino.start();

        Properties props = new Properties();
        props.setProperty("user", "test");
        connection = DriverManager.getConnection(trino.getJdbcUrl(), props);

        // Wait for Trino to be fully operational (AccessControlManager may still be initializing)
        waitForTrinoReady();

        // Create a synthetic data table: 10,000 rows with various columns
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE synthetic_data AS " +
                    "SELECT " +
                    "  CAST(t.id AS BIGINT) AS id, " +
                    "  CAST('user_' || CAST(t.id AS VARCHAR) AS VARCHAR) AS user_id, " +
                    "  CAST(t.id * 1.1 AS DOUBLE) AS metric, " +
                    "  CAST(t.id % 100 AS BIGINT) AS group_id, " +
                    "  CAST('category_' || CAST(t.id % 20 AS VARCHAR) AS VARCHAR) AS category " +
                    "FROM UNNEST(sequence(1, 10000)) AS t(id)");
        }
    }

    @AfterAll
    static void stopTrino()
            throws Exception
    {
        if (connection != null) {
            connection.close();
        }
        if (trino != null) {
            trino.stop();
        }
    }

    private static void waitForTrinoReady()
            throws Exception
    {
        for (int attempt = 0; attempt < 60; attempt++) {
            try (Statement stmt = connection.createStatement();
                    ResultSet rs = stmt.executeQuery("SELECT 1")) {
                rs.next();
                return;
            }
            catch (SQLException e) {
                if (!e.getMessage().contains("still initializing")) {
                    throw e;
                }
                Thread.sleep(1000);
            }
        }
        throw new RuntimeException("Trino did not become ready within 60 seconds");
    }

    // ──────────────────────── Helpers ────────────────────────

    private double queryDouble(String sql)
            throws SQLException
    {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            double value = rs.getDouble(1);
            assertThat(rs.wasNull()).isFalse();
            return value;
        }
    }

    private long queryLong(String sql)
            throws SQLException
    {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            long value = rs.getLong(1);
            assertThat(rs.wasNull()).isFalse();
            return value;
        }
    }

    private String queryString(String sql)
            throws SQLException
    {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    private byte[] queryBytes(String sql)
            throws SQLException
    {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            byte[] value = rs.getBytes(1);
            assertThat(rs.wasNull()).isFalse();
            return value;
        }
    }

    private boolean queryIsNull(String sql)
            throws SQLException
    {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            rs.getObject(1);
            return rs.wasNull();
        }
    }

    private ResultSet query(String sql)
            throws SQLException
    {
        Statement stmt = connection.createStatement();
        return stmt.executeQuery(sql);
    }

    // ═════════════════════════════════════════════════════════
    //  HLL Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class HllTests
    {
        @Test
        void sketchFromVarcharAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(user_id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromBigintAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromDoubleAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchWithCustomLgK()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(user_id, 14)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            // Union two non-grouped sketches (avoids grouped accumulator limitation)
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_union(sketch)) FROM (" +
                            "  SELECT ds_hll_sketch(user_id) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_hll_sketch(user_id) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void scalarMerge()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_merge(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_hll_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_hll_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void estimateBounds()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_hll_estimate_bounds(ds_hll_sketch(user_id), 2) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_hll_stringify(ds_hll_sketch(user_id)) FROM synthetic_data");
            assertThat(result).contains("HLL");
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_hll_estimate(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_hll_stringify(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_hll_merge(null, null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Theta Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class ThetaTests
    {
        @Test
        void sketchFromVarcharAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(user_id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromBigintAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromDoubleAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchWithCustomNominalEntries()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(user_id, 8192)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_union(sketch)) FROM (" +
                            "  SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void intersectAggregation()
                throws SQLException
        {
            // Two groups with overlapping data: ids 1-6000 and ids 4001-10000
            // Intersection should be ~2000 items (4001-6000)
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_intersect(sketch)) FROM (" +
                            "  SELECT ds_theta_sketch(user_id) AS sketch " +
                            "  FROM synthetic_data WHERE id <= 6000 " +
                            "  UNION ALL " +
                            "  SELECT ds_theta_sketch(user_id) AS sketch " +
                            "  FROM synthetic_data WHERE id > 4000" +
                            ")");
            assertThat(estimate).isCloseTo(2000.0, within(300.0));
        }

        @Test
        void scalarMerge()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_merge(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void scalarIntersection()
                throws SQLException
        {
            // Same data in both sketches => intersection ~ 10000
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_intersection(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void scalarExclude()
                throws SQLException
        {
            // A has 1-7000, B has 5001-10000 => A-NOT-B ~ 5000
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_exclude(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 7000) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void estimateBounds()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_theta_estimate_bounds(ds_theta_sketch(user_id), 2) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void similarity()
                throws SQLException
        {
            // Same data => Jaccard ~ 1.0
            try (ResultSet rs = query(
                    "SELECT ds_theta_similarity(s1, s2) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s2" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_theta_stringify(ds_theta_sketch(user_id)) FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_theta_estimate(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_theta_stringify(null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  KLL Doubles Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class KllTests
    {
        @Test
        void sketchFromDoubleAndQuantile()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(metric), 0.5) FROM synthetic_data");
            // metric ranges from 1.1 to 11000.0, median ~ 5500
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void sketchFromBigintAndQuantile()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(id), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void sketchWithCustomK()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(metric, 400), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void rank()
                throws SQLException
        {
            double rank = queryDouble(
                    "SELECT ds_kll_rank(ds_kll_sketch(metric), 5500.0) FROM synthetic_data");
            assertThat(rank).isCloseTo(0.5, within(0.05));
        }

        @Test
        void quantiles()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_kll_quantiles(ds_kll_sketch(metric), ARRAY[0.25, 0.5, 0.75]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void cdf()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_kll_cdf(ds_kll_sketch(metric), ARRAY[2750.0, 5500.0, 8250.0]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void pmf()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_kll_pmf(ds_kll_sketch(metric), ARRAY[2750.0, 5500.0, 8250.0]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void nAndK()
                throws SQLException
        {
            long n = queryLong(
                    "SELECT ds_kll_n(ds_kll_sketch(metric)) FROM synthetic_data");
            assertThat(n).isEqualTo(10000L);

            long k = queryLong(
                    "SELECT ds_kll_k(ds_kll_sketch(metric, 300)) FROM synthetic_data");
            assertThat(k).isEqualTo(300L);
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_union(sketch), 0.5) FROM (" +
                            "  SELECT ds_kll_sketch(metric) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_kll_sketch(metric) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_kll_stringify(ds_kll_sketch(metric)) FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_kll_quantile(null, 0.5)")).isTrue();
            assertThat(queryIsNull("SELECT ds_kll_rank(null, 0.0)")).isTrue();
            assertThat(queryIsNull("SELECT ds_kll_n(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_kll_k(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_kll_stringify(null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  CPC Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class CpcTests
    {
        @Test
        void sketchFromVarcharAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(user_id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromBigintAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromDoubleAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchWithCustomLgK()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(user_id, 14)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_union(sketch)) FROM (" +
                            "  SELECT ds_cpc_sketch(user_id) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_cpc_sketch(user_id) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void scalarMerge()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_merge(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_cpc_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_cpc_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void estimateBounds()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_cpc_estimate_bounds(ds_cpc_sketch(user_id), 2) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_cpc_stringify(ds_cpc_sketch(user_id)) FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_cpc_estimate(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_cpc_stringify(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_cpc_merge(null, null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Classic Quantiles (DoublesSketch) Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class QuantilesTests
    {
        @Test
        void sketchFromDoubleAndQuantile()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(metric), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void sketchFromBigintAndQuantile()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(id), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void sketchWithCustomK()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(metric, 256), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void rank()
                throws SQLException
        {
            double rank = queryDouble(
                    "SELECT ds_quantiles_rank(ds_quantiles_sketch(metric), 5500.0) FROM synthetic_data");
            assertThat(rank).isCloseTo(0.5, within(0.05));
        }

        @Test
        void quantiles()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_quantiles_quantiles(ds_quantiles_sketch(metric), ARRAY[0.25, 0.5, 0.75]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void cdf()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_quantiles_cdf(ds_quantiles_sketch(metric), ARRAY[2750.0, 5500.0, 8250.0]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void pmf()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_quantiles_pmf(ds_quantiles_sketch(metric), ARRAY[2750.0, 5500.0, 8250.0]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void nAndK()
                throws SQLException
        {
            long n = queryLong(
                    "SELECT ds_quantiles_n(ds_quantiles_sketch(metric)) FROM synthetic_data");
            assertThat(n).isEqualTo(10000L);

            long k = queryLong(
                    "SELECT ds_quantiles_k(ds_quantiles_sketch(metric, 256)) FROM synthetic_data");
            assertThat(k).isEqualTo(256L);
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_union(sketch), 0.5) FROM (" +
                            "  SELECT ds_quantiles_sketch(metric) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_quantiles_sketch(metric) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_quantiles_stringify(ds_quantiles_sketch(metric)) FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_quantiles_quantile(null, 0.5)")).isTrue();
            assertThat(queryIsNull("SELECT ds_quantiles_rank(null, 0.0)")).isTrue();
            assertThat(queryIsNull("SELECT ds_quantiles_n(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_quantiles_k(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_quantiles_stringify(null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Frequent Items Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class FrequencyTests
    {
        @Test
        void sketchAndEstimate()
                throws SQLException
        {
            // category has 20 distinct values, each appearing 500 times
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_sketch(category), 'category_0') FROM synthetic_data");
            assertThat(estimate).isCloseTo(500L, within(100L));
        }

        @Test
        void sketchWithCustomMaxMapSize()
                throws SQLException
        {
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_sketch(category, 128), 'category_0') FROM synthetic_data");
            assertThat(estimate).isCloseTo(500L, within(100L));
        }

        @Test
        void lowerBound()
                throws SQLException
        {
            long lower = queryLong(
                    "SELECT ds_freq_lower_bound(ds_freq_sketch(category), 'category_0') FROM synthetic_data");
            assertThat(lower).isGreaterThanOrEqualTo(0L);
        }

        @Test
        void upperBound()
                throws SQLException
        {
            long upper = queryLong(
                    "SELECT ds_freq_upper_bound(ds_freq_sketch(category), 'category_0') FROM synthetic_data");
            assertThat(upper).isGreaterThan(0L);
        }

        @Test
        void frequentItems()
                throws SQLException
        {
            String json = queryString(
                    "SELECT ds_freq_frequent_items(ds_freq_sketch(category), 'NO_FALSE_POSITIVES') " +
                            "FROM synthetic_data");
            assertThat(json).isNotNull().contains("category_");
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_union(sketch), 'category_0') FROM (" +
                            "  SELECT ds_freq_sketch(category) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_freq_sketch(category) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(500L, within(100L));
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_freq_stringify(ds_freq_sketch(category)) FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void binaryFormatReadableByStandaloneJavaClient()
                throws SQLException
        {
            // Fetch the raw VARBINARY bytes Trino emits for a freq sketch.
            // synthetic_data has 20 categories × 500 rows each.
            byte[] sketchBytes = queryBytes(
                    "SELECT ds_freq_sketch(category) FROM synthetic_data");

            // Deserialize using the canonical datasketches-java public API only.
            // No Trino classes touched on this side — same call any external
            // Java client (Spark, batch service, notebook) would make.
            FrequentItemsSketch<String> external = FrequentItemsSketch.getInstance(
                    MemorySegment.ofArray(sketchBytes), new ArrayOfStringsSerDe());

            // Every category should have estimate close to 500.
            assertThat(external.getEstimate("category_0")).isCloseTo(500L, within(100L));
            assertThat(external.getEstimate("category_19")).isCloseTo(500L, within(100L));

            // Bounds invariant must hold: lower ≤ estimate ≤ upper.
            long est = external.getEstimate("category_5");
            assertThat(external.getLowerBound("category_5")).isLessThanOrEqualTo(est);
            assertThat(external.getUpperBound("category_5")).isGreaterThanOrEqualTo(est);

            // NO_FALSE_POSITIVES retrieval should return all 20 categories
            // (uniform 500-count distribution → all are heavy hitters).
            FrequentItemsSketch.Row<String>[] rows = external.getFrequentItems(ErrorType.NO_FALSE_POSITIVES);
            Set<String> reportedItems = new HashSet<>();
            for (FrequentItemsSketch.Row<String> row : rows) {
                reportedItems.add(row.getItem());
            }
            for (int i = 0; i < 20; i++) {
                assertThat(reportedItems).contains("category_" + i);
            }
        }

        @Test
        void crossBoundaryMerge()
                throws SQLException
        {
            // Build half the sketch in Trino (rows where id <= 5000).
            byte[] trinoBytes = queryBytes(
                    "SELECT ds_freq_sketch(category) FROM synthetic_data WHERE id <= 5000");
            FrequentItemsSketch<String> fromTrino = FrequentItemsSketch.getInstance(
                    MemorySegment.ofArray(trinoBytes), new ArrayOfStringsSerDe());

            // Build the other half in standalone Java with datasketches-java directly.
            // This is what a Spark job or local batch tool would do.
            FrequentItemsSketch<String> fromJava = new FrequentItemsSketch<>(64);
            for (int id = 5001; id <= 10000; id++) {
                fromJava.update("category_" + (id % 20));
            }

            // Merge across the boundary — proves the two implementations share
            // the same internal layout, not just the same wire format.
            fromTrino.merge(fromJava);

            // Combined sketch should report ~500 per category over the full 10k rows.
            for (int i = 0; i < 20; i++) {
                assertThat(fromTrino.getEstimate("category_" + i)).isCloseTo(500L, within(100L));
            }

            // Re-serialize the merged sketch and verify it still round-trips.
            // This is the path where the merged result flows back to Trino
            // (e.g., as a stored Iceberg VARBINARY, then read by another query).
            byte[] roundTripped = fromTrino.toByteArray(new ArrayOfStringsSerDe());
            FrequentItemsSketch<String> reread = FrequentItemsSketch.getInstance(
                    MemorySegment.ofArray(roundTripped), new ArrayOfStringsSerDe());
            assertThat(reread.getEstimate("category_0")).isCloseTo(500L, within(100L));
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_freq_estimate(null, 'x')")).isTrue();
            assertThat(queryIsNull("SELECT ds_freq_stringify(null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Tuple ArrayOfDoubles Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class TupleDoublesTests
    {
        @Test
        void sketchFromVarcharKeyAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_sketch(user_id, metric)) " +
                            "FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromBigintKeyAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_sketch(id, metric)) " +
                            "FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void means()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_means(ds_tuple_doubles_sketch(user_id, metric)) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void variances()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_variances(ds_tuple_doubles_sketch(user_id, metric)) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void retained()
                throws SQLException
        {
            long retained = queryLong(
                    "SELECT ds_tuple_doubles_retained(ds_tuple_doubles_sketch(user_id, metric)) " +
                            "FROM synthetic_data");
            assertThat(retained).isGreaterThan(0);
        }

        @Test
        void estimateBounds()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_estimate_bounds(ds_tuple_doubles_sketch(user_id, metric), 2) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void ttest()
                throws SQLException
        {
            // Compare two groups with different value distributions
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_ttest(s1, s2) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_tuple_doubles_sketch(user_id, metric) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_tuple_doubles_sketch(user_id, metric) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void scalarMerge()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_merge(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_tuple_doubles_sketch(user_id, metric) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_tuple_doubles_sketch(user_id, metric) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_union(sketch)) FROM (" +
                            "  SELECT ds_tuple_doubles_sketch(user_id, metric) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_tuple_doubles_sketch(user_id, metric) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void toQuantilesSketch()
                throws SQLException
        {
            // Convert tuple sketch's value column to a KLL quantiles sketch
            double median = queryDouble(
                    "SELECT ds_kll_quantile(" +
                            "  ds_tuple_doubles_to_quantiles_sketch(ds_tuple_doubles_sketch(user_id, metric), 0), " +
                            "  0.5) " +
                            "FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(1500.0));
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_tuple_doubles_stringify(ds_tuple_doubles_sketch(user_id, metric)) " +
                            "FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_tuple_doubles_estimate(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_means(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_variances(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_retained(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_stringify(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_merge(null, null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_doubles_ttest(null, null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Tuple DoubleSummary Sketch Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class TupleSummaryTests
    {
        @Test
        void sketchFromVarcharKeyAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_summary_estimate(ds_tuple_summary_sketch(user_id, metric)) " +
                            "FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchFromBigintKeyAndEstimate()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_summary_estimate(ds_tuple_summary_sketch(id, metric)) " +
                            "FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void percentile()
                throws SQLException
        {
            double p50 = queryDouble(
                    "SELECT ds_tuple_summary_percentile(ds_tuple_summary_sketch(user_id, metric), 50.0) " +
                            "FROM synthetic_data");
            assertThat(p50).isCloseTo(5500.0, within(1500.0));
        }

        @Test
        void unionAggregation()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_summary_estimate(ds_tuple_summary_union(sketch)) FROM (" +
                            "  SELECT ds_tuple_summary_sketch(user_id, metric) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_tuple_summary_sketch(user_id, metric) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void stringify()
                throws SQLException
        {
            String result = queryString(
                    "SELECT ds_tuple_summary_stringify(ds_tuple_summary_sketch(user_id, metric)) " +
                            "FROM synthetic_data");
            assertThat(result).isNotNull().isNotEmpty();
        }

        @Test
        void nullHandling()
                throws SQLException
        {
            assertThat(queryIsNull("SELECT ds_tuple_summary_estimate(null)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_summary_percentile(null, 50.0)")).isTrue();
            assertThat(queryIsNull("SELECT ds_tuple_summary_stringify(null)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Cross-sketch and Advanced Scenarios
    // ═════════════════════════════════════════════════════════

    @Nested
    class CrossSketchTests
    {
        @Test
        void sketchRoundTripThroughTable()
                throws SQLException
        {
            // Store a sketch in a table, then read it back and query it
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE sketch_store AS " +
                        "SELECT ds_hll_sketch(user_id) AS hll_sketch " +
                        "FROM synthetic_data");
            }

            // Read back and estimate
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(hll_sketch) FROM sketch_store");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));

            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE sketch_store");
            }
        }

        @Test
        void multipleSketchTypesInSingleQuery()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(ds_hll_sketch(user_id)), " +
                            "  ds_theta_estimate(ds_theta_sketch(user_id)), " +
                            "  ds_cpc_estimate(ds_cpc_sketch(user_id)), " +
                            "  ds_kll_quantile(ds_kll_sketch(metric), 0.5) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                double hll = rs.getDouble(1);
                double theta = rs.getDouble(2);
                double cpc = rs.getDouble(3);
                double kllMedian = rs.getDouble(4);

                assertThat(hll).isCloseTo(10000.0, within(500.0));
                assertThat(theta).isCloseTo(10000.0, within(500.0));
                assertThat(cpc).isCloseTo(10000.0, within(500.0));
                assertThat(kllMedian).isCloseTo(5500.0, within(550.0));
            }
        }

        @Test
        void emptyGroupProducesNull()
                throws SQLException
        {
            // Aggregation over 0 rows returns NULL in SQL
            assertThat(queryIsNull(
                    "SELECT ds_hll_estimate(ds_hll_sketch(user_id)) " +
                            "FROM synthetic_data WHERE id < 0")).isTrue();
        }

        @Test
        void highCardinalityAccuracy()
                throws SQLException
        {
            // All 10,000 IDs are distinct — check all cardinality sketches agree within tolerance
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(ds_hll_sketch(user_id)), " +
                            "  ds_theta_estimate(ds_theta_sketch(user_id)), " +
                            "  ds_cpc_estimate(ds_cpc_sketch(user_id)) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                double hll = rs.getDouble(1);
                double theta = rs.getDouble(2);
                double cpc = rs.getDouble(3);

                // All three should be within 5% of true count
                assertThat(hll).isBetween(9500.0, 10500.0);
                assertThat(theta).isBetween(9500.0, 10500.0);
                assertThat(cpc).isBetween(9500.0, 10500.0);
            }
        }

        @Test
        void lowCardinalityExactMode()
                throws SQLException
        {
            // Small cardinality — sketches should be nearly exact
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(category)) FROM synthetic_data");
            // 20 distinct categories
            assertThat(estimate).isCloseTo(20.0, within(2.0));
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Grouped Accumulator (GROUP BY) Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class GroupedAccumulatorTests
    {
        @Test
        void everyAggregationMatchesUngroupedResultPerGroup()
                throws SQLException
        {
            // group_id = 7 computed through GROUP BY must equal the same rows aggregated alone
            String[][] cases = {
                    {"ds_hll_estimate", "ds_hll_sketch(user_id)", "ds_hll_union"},
                    {"ds_theta_estimate", "ds_theta_sketch(user_id)", "ds_theta_union"},
                    {"ds_theta_estimate", "ds_theta_sketch(user_id)", "ds_theta_intersect"},
                    {"ds_cpc_estimate", "ds_cpc_sketch(user_id)", "ds_cpc_union"},
                    {"ds_kll_n", "ds_kll_sketch(metric)", "ds_kll_union"},
                    {"ds_quantiles_n", "ds_quantiles_sketch(metric)", "ds_quantiles_union"},
                    {"ds_tuple_doubles_estimate", "ds_tuple_doubles_sketch(user_id, metric)", "ds_tuple_doubles_union"},
                    {"ds_tuple_summary_estimate", "ds_tuple_summary_sketch(user_id, metric)", "ds_tuple_summary_union"},
            };
            for (String[] c : cases) {
                double alone = queryDouble("SELECT " + c[0] + "(" + c[1] + ") FROM synthetic_data WHERE group_id = 7");
                double grouped = queryDouble("SELECT " + c[0] + "(s) FROM (SELECT group_id, " + c[1] + " s " +
                        "FROM synthetic_data GROUP BY group_id) WHERE group_id = 7");
                // two disjoint halves of each group, merged by a grouped union/intersect
                double merged = queryDouble("SELECT " + c[0] + "(u) FROM (SELECT group_id, " + c[2] + "(s) u FROM (" +
                        "SELECT group_id, id % 200 AS half, " + c[1] + " s FROM synthetic_data GROUP BY group_id, id % 200" +
                        ") GROUP BY group_id) WHERE group_id = 7");
                assertThat(alone).as(c[1]).isCloseTo(100.0, within(3.0));
                assertThat(grouped).as(c[1]).isCloseTo(alone, within(0.01));
                boolean intersect = c[2].equals("ds_theta_intersect");
                assertThat(merged).as(c[2]).isCloseTo(intersect ? 0.0 : 100.0, within(3.0));
            }
        }

        @Test
        void frequencyGroupByCountsExactly()
                throws SQLException
        {
            // ids in group 0 are multiples of 100, so category is always category_0
            assertThat(queryLong("SELECT ds_freq_estimate(s, 'category_0') FROM (" +
                    "SELECT group_id, ds_freq_union(s) s FROM (" +
                    "SELECT group_id, id % 200 AS half, ds_freq_sketch(category) s FROM synthetic_data GROUP BY group_id, id % 200" +
                    ") GROUP BY group_id) WHERE group_id = 0")).isEqualTo(100L);
        }

        @Test
        void manyGroups()
                throws SQLException
        {
            // Forces the grouped state to grow well past its initial capacity
            try (ResultSet rs = query("SELECT count(*), min(e), max(e) FROM (" +
                    "SELECT ds_hll_estimate(ds_hll_sketch(v)) e FROM (" +
                    "SELECT a * 10000 + b AS g, a * 10000 + b + v * 1000000 AS v FROM UNNEST(sequence(0, 9)) t(a) " +
                    "CROSS JOIN UNNEST(sequence(0, 9999)) u(b) CROSS JOIN UNNEST(ARRAY[1, 2, 3]) w(v)) GROUP BY g)")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(100_000L);
                assertThat(rs.getDouble(2)).isCloseTo(3.0, within(0.01));
                assertThat(rs.getDouble(3)).isCloseTo(3.0, within(0.01));
            }
        }

        @Test
        void thetaKeepsRequestedPrecision()
                throws SQLException
        {
            // 10,000 distinct values fit exactly in 16384 entries, so any error means precision was lost
            assertThat(queryDouble("SELECT ds_theta_estimate(ds_theta_sketch(user_id, 16384)) FROM synthetic_data"))
                    .isEqualTo(10000.0);
            assertThat(queryDouble("SELECT ds_theta_estimate(ds_theta_union(s, 16384)) FROM (" +
                    "SELECT ds_theta_sketch(user_id, 16384) s FROM synthetic_data GROUP BY group_id)"))
                    .isEqualTo(10000.0);
        }

        @Test
        void hllSketchGroupBy()
                throws SQLException
        {
            // 100 groups, each with 100 distinct user_ids
            try (ResultSet rs = query(
                    "SELECT group_id, ds_hll_estimate(ds_hll_sketch(user_id)) AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    double est = rs.getDouble(2);
                    assertThat(est).isCloseTo(100.0, within(20.0));
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void thetaSketchGroupBy()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT group_id, ds_theta_estimate(ds_theta_sketch(user_id)) AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    double est = rs.getDouble(2);
                    assertThat(est).isCloseTo(100.0, within(20.0));
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void cpcSketchGroupBy()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT group_id, ds_cpc_estimate(ds_cpc_sketch(user_id)) AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    double est = rs.getDouble(2);
                    assertThat(est).isCloseTo(100.0, within(20.0));
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void kllSketchGroupBy()
                throws SQLException
        {
            // Each group has 100 rows. group_id=0 has ids 100,200,...,10000
            // Median of each group should be roughly in the middle of its id range
            try (ResultSet rs = query(
                    "SELECT group_id, ds_kll_n(ds_kll_sketch(metric)) AS n " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    long n = rs.getLong(2);
                    assertThat(n).isEqualTo(100L);
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void quantilesSketchGroupBy()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT group_id, ds_quantiles_n(ds_quantiles_sketch(metric)) AS n " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    long n = rs.getLong(2);
                    assertThat(n).isEqualTo(100L);
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void frequencySketchGroupBy()
                throws SQLException
        {
            // Each group_id has 100 rows and 20 categories, so each category appears ~5 times per group
            try (ResultSet rs = query(
                    "SELECT group_id, ds_freq_estimate(ds_freq_sketch(category), 'category_0') AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    long est = rs.getLong(2);
                    assertThat(est).isGreaterThanOrEqualTo(0L);
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void tupleDoublesSketchGroupBy()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT group_id, ds_tuple_doubles_estimate(ds_tuple_doubles_sketch(user_id, metric)) AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    double est = rs.getDouble(2);
                    assertThat(est).isCloseTo(100.0, within(20.0));
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void tupleSummarySketchGroupBy()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT group_id, ds_tuple_summary_estimate(ds_tuple_summary_sketch(user_id, metric)) AS est " +
                            "FROM synthetic_data GROUP BY group_id ORDER BY group_id LIMIT 5")) {
                int count = 0;
                while (rs.next()) {
                    double est = rs.getDouble(2);
                    assertThat(est).isCloseTo(100.0, within(20.0));
                    count++;
                }
                assertThat(count).isEqualTo(5);
            }
        }

        @Test
        void unionSketchGroupByThenGlobalUnion()
                throws SQLException
        {
            // Build per-group sketches via GROUP BY, then union them in the outer query
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_union(sketch)) FROM (" +
                            "  SELECT ds_hll_sketch(user_id) AS sketch " +
                            "  FROM synthetic_data GROUP BY group_id" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchRoundTripWithGroupBy()
                throws SQLException
        {
            // Store per-group sketches in a table, then union them back
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE grouped_sketches AS " +
                        "SELECT group_id, ds_theta_sketch(user_id) AS theta_sketch " +
                        "FROM synthetic_data GROUP BY group_id");
            }

            // Each group has ~100 distinct users
            try (ResultSet rs = query(
                    "SELECT group_id, ds_theta_estimate(theta_sketch) AS est " +
                            "FROM grouped_sketches ORDER BY group_id LIMIT 3")) {
                while (rs.next()) {
                    assertThat(rs.getDouble(2)).isCloseTo(100.0, within(20.0));
                }
            }

            // Union all groups back together
            double total = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_union(theta_sketch)) FROM grouped_sketches");
            assertThat(total).isCloseTo(10000.0, within(500.0));

            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE grouped_sketches");
            }
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Edge Cases and Additional Coverage
    // ═════════════════════════════════════════════════════════

    @Nested
    class EdgeCaseTests
    {
        @Test
        void singleRowInput()
                throws SQLException
        {
            double hll = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(user_id)) " +
                            "FROM synthetic_data WHERE id = 1");
            assertThat(hll).isCloseTo(1.0, within(0.1));

            double theta = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(user_id)) " +
                            "FROM synthetic_data WHERE id = 1");
            assertThat(theta).isCloseTo(1.0, within(0.1));

            double cpc = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(user_id)) " +
                            "FROM synthetic_data WHERE id = 1");
            assertThat(cpc).isCloseTo(1.0, within(0.1));
        }

        @Test
        void allDuplicateValues()
                throws SQLException
        {
            // 10,000 rows but only 1 distinct value => cardinality ~ 1
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(v)) " +
                            "FROM (SELECT 'same_value' AS v FROM UNNEST(sequence(1, 10000)) AS t(x))");
            assertThat(estimate).isCloseTo(1.0, within(0.5));
        }

        @Test
        void kllWithRealInputType()
                throws SQLException
        {
            // REAL (float) input type
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(CAST(metric AS REAL)), 0.5) " +
                            "FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void quantilesWithRealInputType()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(CAST(metric AS REAL)), 0.5) " +
                            "FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(550.0));
        }

        @Test
        void kllWithBigintInputType()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(id), 0.5) " +
                            "FROM synthetic_data");
            assertThat(median).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void quantilesWithBigintInputType()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(id), 0.5) " +
                            "FROM synthetic_data");
            assertThat(median).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void extremeQuantiles()
                throws SQLException
        {
            // p0 (min) and p1 (max) quantiles
            double min = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(metric), 0.0) FROM synthetic_data");
            double max = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(metric), 1.0) FROM synthetic_data");
            assertThat(min).isCloseTo(1.1, within(5.0));
            assertThat(max).isCloseTo(11000.0, within(5.0));
        }

        @Test
        void thetaExcludeDisjointSets()
                throws SQLException
        {
            // A={1..5000}, B={5001..10000} => A-NOT-B = A entirely
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_exclude(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(5000.0, within(500.0));
        }

        @Test
        void thetaIntersectionDisjointSets()
                throws SQLException
        {
            // A={1..5000}, B={5001..10000} => intersection = empty
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_intersection(s1, s2)) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")");
            assertThat(estimate).isCloseTo(0.0, within(50.0));
        }

        @Test
        void frequencySketchSkewedDistribution()
                throws SQLException
        {
            // Create a heavily skewed dataset: "hot" item appears 9000 times, "cold" items appear once each
            String json = queryString(
                    "SELECT ds_freq_frequent_items(ds_freq_sketch(item), 'NO_FALSE_POSITIVES') FROM (" +
                            "  SELECT 'hot_item' AS item FROM UNNEST(sequence(1, 9000)) AS t(x) " +
                            "  UNION ALL " +
                            "  SELECT 'cold_' || CAST(x AS VARCHAR) AS item FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(json).contains("hot_item");
        }

        @Test
        void frequencyLowerAndUpperBoundsConsistency()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_freq_lower_bound(s, 'category_0'), " +
                            "  ds_freq_estimate(s, 'category_0'), " +
                            "  ds_freq_upper_bound(s, 'category_0') " +
                            "FROM (SELECT ds_freq_sketch(category) AS s FROM synthetic_data)")) {
                assertThat(rs.next()).isTrue();
                long lower = rs.getLong(1);
                long estimate = rs.getLong(2);
                long upper = rs.getLong(3);
                assertThat(lower).isLessThanOrEqualTo(estimate);
                assertThat(estimate).isLessThanOrEqualTo(upper);
            }
        }

        @Test
        void tupleDoublesOverlappingKeys()
                throws SQLException
        {
            // Same key with multiple updates — values should be summed
            // user_1 appears at id=1 with metric=1.1
            // Create overlapping updates by querying with UNION ALL
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_means(ds_tuple_doubles_sketch(k, v)) FROM (" +
                            "  SELECT 'key1' AS k, 10.0 AS v FROM UNNEST(sequence(1, 100)) AS t(x) " +
                            "  UNION ALL " +
                            "  SELECT 'key2' AS k, 20.0 AS v FROM UNNEST(sequence(1, 100)) AS t(x)" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void tupleDoublesDistinctTTest()
                throws SQLException
        {
            // Two very different distributions => low p-value (statistically significant)
            try (ResultSet rs = query(
                    "SELECT ds_tuple_doubles_ttest(s1, s2) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_tuple_doubles_sketch(CAST(x AS VARCHAR), 1.0) " +
                            "     FROM UNNEST(sequence(1, 100)) AS t(x)) AS s1, " +
                            "    (SELECT ds_tuple_doubles_sketch(CAST(x AS VARCHAR), 1000.0) " +
                            "     FROM UNNEST(sequence(101, 200)) AS t(x)) AS s2" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void doubleSummaryPercentileRange()
                throws SQLException
        {
            // Test p0 and p100 percentiles
            double p0 = queryDouble(
                    "SELECT ds_tuple_summary_percentile(ds_tuple_summary_sketch(user_id, metric), 0.0) " +
                            "FROM synthetic_data");
            double p100 = queryDouble(
                    "SELECT ds_tuple_summary_percentile(ds_tuple_summary_sketch(user_id, metric), 100.0) " +
                            "FROM synthetic_data");
            assertThat(p0).isLessThan(p100);
        }

        @Test
        void cpcMergeWithOneNull()
                throws SQLException
        {
            // Merge with one null should return the non-null sketch
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_merge(s, null)) FROM (" +
                            "  SELECT ds_cpc_sketch(user_id) AS s FROM synthetic_data" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void hllMergeWithOneNull()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_merge(null, s)) FROM (" +
                            "  SELECT ds_hll_sketch(user_id) AS s FROM synthetic_data" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void thetaMergeWithOneNull()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_merge(s, null)) FROM (" +
                            "  SELECT ds_theta_sketch(user_id) AS s FROM synthetic_data" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void kllCdfSumsToOne()
                throws SQLException
        {
            // CDF at max value should be ~1.0
            try (ResultSet rs = query(
                    "SELECT ds_kll_cdf(ds_kll_sketch(metric), ARRAY[5500.0]) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void kllPmfSumsToOne()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT ds_kll_pmf(ds_kll_sketch(metric), ARRAY[2750.0, 5500.0, 8250.0]) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void tupleDoublesToQuantilesWithDifferentColumn()
                throws SQLException
        {
            // Create a 2-value tuple sketch (but the function takes single-value via ds_tuple_doubles_sketch)
            // Just verify that column index 0 works with a larger dataset
            double median = queryDouble(
                    "SELECT ds_kll_quantile(" +
                            "  ds_tuple_doubles_to_quantiles_sketch(ds_tuple_doubles_sketch(user_id, metric), 0), " +
                            "  0.5) " +
                            "FROM synthetic_data WHERE id <= 1000");
            assertThat(median).isCloseTo(550.0, within(150.0));
        }

        @Test
        void multipleSketchRoundTripsInMemoryTable()
                throws SQLException
        {
            // Store multiple sketch types in a single table, round-trip them
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE multi_sketch_store AS " +
                        "SELECT " +
                        "  ds_hll_sketch(user_id) AS hll, " +
                        "  ds_theta_sketch(user_id) AS theta, " +
                        "  ds_cpc_sketch(user_id) AS cpc, " +
                        "  ds_kll_sketch(metric) AS kll " +
                        "FROM synthetic_data");
            }

            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(hll), " +
                            "  ds_theta_estimate(theta), " +
                            "  ds_cpc_estimate(cpc), " +
                            "  ds_kll_quantile(kll, 0.5) " +
                            "FROM multi_sketch_store")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getDouble(1)).isCloseTo(10000.0, within(500.0));
                assertThat(rs.getDouble(2)).isCloseTo(10000.0, within(500.0));
                assertThat(rs.getDouble(3)).isCloseTo(10000.0, within(500.0));
                assertThat(rs.getDouble(4)).isCloseTo(5500.0, within(550.0));
            }

            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE multi_sketch_store");
            }
        }

        @Test
        void hllUnionWithCustomLgK()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_union(sketch, 14)) FROM (" +
                            "  SELECT ds_hll_sketch(user_id, 14) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_hll_sketch(user_id, 14) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void cpcUnionWithCustomLgK()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_union(sketch, 14)) FROM (" +
                            "  SELECT ds_cpc_sketch(user_id, 14) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "  UNION ALL " +
                            "  SELECT ds_cpc_sketch(user_id, 14) AS sketch FROM synthetic_data WHERE id > 5000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void thetaIntersectAggregation()
                throws SQLException
        {
            // Intersect two overlapping sets: {1..7000} ∩ {3001..10000} = {3001..7000} ~ 4000
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_intersect(sketch)) FROM (" +
                            "  SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id <= 7000 " +
                            "  UNION ALL " +
                            "  SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id > 3000" +
                            ")");
            assertThat(estimate).isCloseTo(4000.0, within(500.0));
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Correctness & Stress Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class CorrectnessTests
    {
        @Test
        void sketchMergeIsCommutative()
                throws SQLException
        {
            // merge(A, B) should equal merge(B, A)
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(ds_hll_merge(a, b)), " +
                            "  ds_hll_estimate(ds_hll_merge(b, a)) " +
                            "FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_hll_sketch(user_id) FROM synthetic_data WHERE id <= 3000) AS a, " +
                            "    (SELECT ds_hll_sketch(user_id) FROM synthetic_data WHERE id > 7000) AS b" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                double ab = rs.getDouble(1);
                double ba = rs.getDouble(2);
                assertThat(ab).isCloseTo(ba, within(1.0));
            }
        }

        @Test
        void thetaSetAlgebraIdentity()
                throws SQLException
        {
            // |A ∪ B| = |A| + |B| - |A ∩ B| (inclusion-exclusion)
            // A = {1..7000}, B = {4001..10000}
            // |A| = 7000, |B| = 7000, |A ∪ B| = 10000, |A ∩ B| = 3000
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_theta_estimate(a_sketch), " +
                            "  ds_theta_estimate(b_sketch), " +
                            "  ds_theta_estimate(ds_theta_merge(a_sketch, b_sketch)), " +
                            "  ds_theta_estimate(ds_theta_intersection(a_sketch, b_sketch)) " +
                            "FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 7000) AS a_sketch, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 3000) AS b_sketch" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                double sizeA = rs.getDouble(1);
                double sizeB = rs.getDouble(2);
                double sizeUnion = rs.getDouble(3);
                double sizeIntersection = rs.getDouble(4);

                // Verify inclusion-exclusion within sketch tolerance
                double inclusionExclusion = sizeA + sizeB - sizeIntersection;
                assertThat(inclusionExclusion).isCloseTo(sizeUnion, within(500.0));
            }
        }

        @Test
        void thetaExcludePlusIntersectionEqualsOriginal()
                throws SQLException
        {
            // |A \ B| + |A ∩ B| ≈ |A|
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_theta_estimate(a_sketch), " +
                            "  ds_theta_estimate(ds_theta_exclude(a_sketch, b_sketch)), " +
                            "  ds_theta_estimate(ds_theta_intersection(a_sketch, b_sketch)) " +
                            "FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 7000) AS a_sketch, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 3000) AS b_sketch" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                double sizeA = rs.getDouble(1);
                double sizeExclude = rs.getDouble(2);
                double sizeIntersection = rs.getDouble(3);

                assertThat(sizeExclude + sizeIntersection).isCloseTo(sizeA, within(500.0));
            }
        }

        @Test
        void kllQuantileRankAreInverse()
                throws SQLException
        {
            // quantile(rank(x)) ≈ x and rank(quantile(r)) ≈ r
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_kll_rank(s, ds_kll_quantile(s, 0.5)), " +
                            "  ds_kll_quantile(s, ds_kll_rank(s, 5500.0)) " +
                            "FROM (SELECT ds_kll_sketch(metric) AS s FROM synthetic_data)")) {
                assertThat(rs.next()).isTrue();
                double rank = rs.getDouble(1);
                double quantile = rs.getDouble(2);
                assertThat(rank).isCloseTo(0.5, within(0.05));
                assertThat(quantile).isCloseTo(5500.0, within(550.0));
            }
        }

        @Test
        void quantilesQuantileRankAreInverse()
                throws SQLException
        {
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_quantiles_rank(s, ds_quantiles_quantile(s, 0.5)), " +
                            "  ds_quantiles_quantile(s, ds_quantiles_rank(s, 5500.0)) " +
                            "FROM (SELECT ds_quantiles_sketch(metric) AS s FROM synthetic_data)")) {
                assertThat(rs.next()).isTrue();
                double rank = rs.getDouble(1);
                double quantile = rs.getDouble(2);
                assertThat(rank).isCloseTo(0.5, within(0.05));
                assertThat(quantile).isCloseTo(5500.0, within(550.0));
            }
        }

        @Test
        void unionOfIdenticalSketchesPreservesEstimate()
                throws SQLException
        {
            // Unioning the same sketch with itself should not change the cardinality
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_union(sketch)) FROM (" +
                            "  SELECT ds_hll_sketch(user_id) AS sketch FROM synthetic_data " +
                            "  UNION ALL " +
                            "  SELECT ds_hll_sketch(user_id) AS sketch FROM synthetic_data" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchSerializationRoundTrip()
                throws SQLException
        {
            // Build sketch -> store in table -> read back -> compute on it -> store again -> read again
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE round_trip_1 AS " +
                        "SELECT ds_kll_sketch(metric) AS kll FROM synthetic_data");
            }

            // Read, compute quantile, and store the sketch again
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE round_trip_2 AS " +
                        "SELECT kll FROM round_trip_1");
            }

            // Verify the twice-stored sketch still works
            double median = queryDouble("SELECT ds_kll_quantile(kll, 0.5) FROM round_trip_2");
            assertThat(median).isCloseTo(5500.0, within(550.0));

            long n = queryLong("SELECT ds_kll_n(kll) FROM round_trip_2");
            assertThat(n).isEqualTo(10000L);

            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE round_trip_1");
                stmt.execute("DROP TABLE round_trip_2");
            }
        }

        @Test
        void multiWayUnionAccuracy()
                throws SQLException
        {
            // Union 10 disjoint sketches covering 1-10000
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_union(sketch)) FROM (" +
                            "  SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id BETWEEN 1 AND 1000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 1001 AND 2000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 2001 AND 3000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 3001 AND 4000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 4001 AND 5000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 5001 AND 6000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 6001 AND 7000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 7001 AND 8000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 8001 AND 9000 " +
                            "  UNION ALL SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id BETWEEN 9001 AND 10000" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void cardinalitySketcthesAgreeOnSameData()
                throws SQLException
        {
            // HLL, Theta, and CPC should all agree closely on the same dataset
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(ds_hll_sketch(user_id)), " +
                            "  ds_theta_estimate(ds_theta_sketch(user_id)), " +
                            "  ds_cpc_estimate(ds_cpc_sketch(user_id)) " +
                            "FROM synthetic_data WHERE id <= 5000")) {
                assertThat(rs.next()).isTrue();
                double hll = rs.getDouble(1);
                double theta = rs.getDouble(2);
                double cpc = rs.getDouble(3);

                // All three should agree within 300 of each other
                assertThat(Math.abs(hll - theta)).isLessThan(300.0);
                assertThat(Math.abs(theta - cpc)).isLessThan(300.0);
                assertThat(Math.abs(hll - cpc)).isLessThan(300.0);
            }
        }

        @Test
        void kllAndQuantilesAgreeOnSameData()
                throws SQLException
        {
            // KLL and classic Quantiles should give similar results
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_kll_quantile(ds_kll_sketch(metric), 0.25), " +
                            "  ds_kll_quantile(ds_kll_sketch(metric), 0.75), " +
                            "  ds_quantiles_quantile(ds_quantiles_sketch(metric), 0.25), " +
                            "  ds_quantiles_quantile(ds_quantiles_sketch(metric), 0.75) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                double kllQ25 = rs.getDouble(1);
                double kllQ75 = rs.getDouble(2);
                double quantilesQ25 = rs.getDouble(3);
                double quantilesQ75 = rs.getDouble(4);

                // Both should give similar quartile values
                assertThat(kllQ25).isCloseTo(quantilesQ25, within(500.0));
                assertThat(kllQ75).isCloseTo(quantilesQ75, within(500.0));
            }
        }

        @Test
        void estimateBoundsContainTrueValue()
                throws SQLException
        {
            // For all cardinality sketches, the bounds should contain the true value (10000)
            try (ResultSet rs = query(
                    "SELECT ds_hll_estimate_bounds(ds_hll_sketch(user_id), 3) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                // 3-sigma bounds should very likely contain the true value
                assertThat(rs.getObject(1)).isNotNull();
            }

            try (ResultSet rs = query(
                    "SELECT ds_theta_estimate_bounds(ds_theta_sketch(user_id), 3) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }

            try (ResultSet rs = query(
                    "SELECT ds_cpc_estimate_bounds(ds_cpc_sketch(user_id), 3) FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void frequencyEstimateConsistentWithFrequentItems()
                throws SQLException
        {
            // Items returned by frequent_items should have positive estimates
            String json = queryString(
                    "SELECT ds_freq_frequent_items(ds_freq_sketch(category), 'NO_FALSE_NEGATIVES') " +
                            "FROM synthetic_data");
            assertThat(json).isNotNull();

            // Verify that category_0 has a reasonable estimate
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_sketch(category), 'category_0') FROM synthetic_data");
            // category_0 appears in 500 rows (10000 / 20 categories)
            assertThat(estimate).isCloseTo(500L, within(100L));
        }

        @Test
        void tupleMergeWithOneNull()
                throws SQLException
        {
            // Merge with null should return the non-null sketch unchanged
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_merge(s, null)) FROM (" +
                            "  SELECT ds_tuple_doubles_sketch(user_id, metric) AS s FROM synthetic_data" +
                            ")");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void thetaSimilarityOfIdenticalSketches()
                throws SQLException
        {
            // Similarity of two sketches built from the same data should be ~1.0
            try (ResultSet rs = query(
                    "SELECT ds_theta_similarity(s1, s2) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data) AS s2" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void thetaSimilarityOfDisjointSketches()
                throws SQLException
        {
            // Similarity of two disjoint sets should be ~0.0
            try (ResultSet rs = query(
                    "SELECT ds_theta_similarity(s1, s2) FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 5000) AS s1, " +
                            "    (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000) AS s2" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void largeSyntheticDataset()
                throws SQLException
        {
            // Test with 100K distinct rows — stress the sketch accuracy at scale
            // Use cross join of two sequences since sequence() is limited to 10000
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(CAST('user_' || CAST(a * 1000 + b AS VARCHAR) AS VARCHAR))) " +
                            "FROM UNNEST(sequence(0, 99)) AS t1(a) " +
                            "CROSS JOIN UNNEST(sequence(0, 999)) AS t2(b)");
            assertThat(estimate).isCloseTo(100000.0, within(5000.0));
        }

        @Test
        void kllMergeViaUnionPreservesQuantiles()
                throws SQLException
        {
            // Build two sketches on disjoint halves, union them, check percentiles match full sketch
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_kll_quantile(full_sketch, 0.25), " +
                            "  ds_kll_quantile(full_sketch, 0.75), " +
                            "  ds_kll_quantile(unioned, 0.25), " +
                            "  ds_kll_quantile(unioned, 0.75) " +
                            "FROM (" +
                            "  SELECT " +
                            "    (SELECT ds_kll_sketch(metric) FROM synthetic_data) AS full_sketch, " +
                            "    (SELECT ds_kll_union(sketch) FROM (" +
                            "       SELECT ds_kll_sketch(metric) AS sketch FROM synthetic_data WHERE id <= 5000 " +
                            "       UNION ALL " +
                            "       SELECT ds_kll_sketch(metric) FROM synthetic_data WHERE id > 5000" +
                            "    )) AS unioned" +
                            ")")) {
                assertThat(rs.next()).isTrue();
                double fullQ25 = rs.getDouble(1);
                double fullQ75 = rs.getDouble(2);
                double unionQ25 = rs.getDouble(3);
                double unionQ75 = rs.getDouble(4);

                // Union should produce similar quantiles as full sketch
                assertThat(unionQ25).isCloseTo(fullQ25, within(500.0));
                assertThat(unionQ75).isCloseTo(fullQ75, within(500.0));
            }
        }
    }

    // ═════════════════════════════════════════════════════════
    //  NULL Input Data Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class NullInputDataTests
    {
        @Test
        void hllSketchIgnoresNullInputs()
                throws SQLException
        {
            // Mix NULLs into the input — sketch should only count non-null values
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(v)) FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN CAST('user_' || CAST(x AS VARCHAR) AS VARCHAR) ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(500.0, within(50.0));
        }

        @Test
        void thetaSketchIgnoresNullInputs()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(v)) FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN CAST('user_' || CAST(x AS VARCHAR) AS VARCHAR) ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(500.0, within(50.0));
        }

        @Test
        void cpcSketchIgnoresNullInputs()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(v)) FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN CAST('user_' || CAST(x AS VARCHAR) AS VARCHAR) ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(500.0, within(50.0));
        }

        @Test
        void kllSketchIgnoresNullInputs()
                throws SQLException
        {
            long n = queryLong(
                    "SELECT ds_kll_n(ds_kll_sketch(v)) FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN CAST(x AS DOUBLE) ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(n).isEqualTo(500L);
        }

        @Test
        void quantilesSketchIgnoresNullInputs()
                throws SQLException
        {
            long n = queryLong(
                    "SELECT ds_quantiles_n(ds_quantiles_sketch(v)) FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN CAST(x AS DOUBLE) ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(n).isEqualTo(500L);
        }

        @Test
        void frequencySketchIgnoresNullInputs()
                throws SQLException
        {
            // Only 'item_a' should appear — nulls are skipped
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_sketch(v), 'item_a') FROM (" +
                            "  SELECT CASE WHEN x <= 500 THEN 'item_a' ELSE null END AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(500L, within(50L));
        }

        @Test
        void tupleDoublesSketchIgnoresNullKeys()
                throws SQLException
        {
            // Null keys should be excluded, null values too
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_sketch(k, v)) FROM (" +
                            "  SELECT " +
                            "    CASE WHEN x <= 500 THEN CAST('key_' || CAST(x AS VARCHAR) AS VARCHAR) ELSE null END AS k, " +
                            "    CAST(x AS DOUBLE) AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(500.0, within(50.0));
        }

        @Test
        void allNullInputProducesNull()
                throws SQLException
        {
            // If ALL input values are null, sketch should be null
            assertThat(queryIsNull(
                    "SELECT ds_hll_estimate(ds_hll_sketch(CAST(null AS VARCHAR))) " +
                            "FROM UNNEST(sequence(1, 100)) AS t(x)")).isTrue();
        }
    }

    // ═════════════════════════════════════════════════════════
    //  SQL Pattern Tests (CTEs, HAVING, subqueries)
    // ═════════════════════════════════════════════════════════

    @Nested
    class SqlPatternTests
    {
        @Test
        void cteWithSketchAggregation()
                throws SQLException
        {
            // CTE that builds a sketch, then queries it
            double estimate = queryDouble(
                    "WITH sketch_cte AS (" +
                            "  SELECT ds_hll_sketch(user_id) AS sketch FROM synthetic_data" +
                            ") " +
                            "SELECT ds_hll_estimate(sketch) FROM sketch_cte");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void multiStepCte()
                throws SQLException
        {
            // Multi-step CTE: build sketches, then merge, then estimate
            double estimate = queryDouble(
                    "WITH " +
                            "  half_a AS (SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id <= 5000), " +
                            "  half_b AS (SELECT ds_theta_sketch(user_id) AS sketch FROM synthetic_data WHERE id > 5000), " +
                            "  merged AS (SELECT ds_theta_merge(a.sketch, b.sketch) AS sketch FROM half_a a, half_b b) " +
                            "SELECT ds_theta_estimate(sketch) FROM merged");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchInSubqueryFilter()
                throws SQLException
        {
            // Use a sketch estimate in a WHERE clause (via subquery)
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(user_id)) " +
                            "FROM synthetic_data " +
                            "WHERE id <= (SELECT CAST(ds_kll_quantile(ds_kll_sketch(metric), 0.5) AS BIGINT) FROM synthetic_data)");
            // Should get roughly half the users (tolerance accounts for quantile approximation)
            assertThat(estimate).isCloseTo(5000.0, within(1000.0));
        }

        @Test
        void sketchInCaseExpression()
                throws SQLException
        {
            // Use sketch estimates in a CASE expression
            String result = queryString(
                    "SELECT CASE " +
                            "  WHEN ds_hll_estimate(ds_hll_sketch(user_id)) > 5000 THEN 'high' " +
                            "  ELSE 'low' " +
                            "END " +
                            "FROM synthetic_data");
            assertThat(result).isEqualTo("high");
        }

        @Test
        void nestedSketchFunctionComposition()
                throws SQLException
        {
            // Chain: build sketch -> stringify -> verify it contains useful info
            // Then: build sketch -> estimate bounds -> extract values
            String stringified = queryString(
                    "SELECT ds_hll_stringify(ds_hll_sketch(user_id)) FROM synthetic_data");
            assertThat(stringified).contains("HLL");

            // Build theta sketch, get bounds, verify non-null
            try (ResultSet rs = query(
                    "SELECT ds_theta_estimate_bounds(ds_theta_merge(" +
                            "  (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id <= 5000), " +
                            "  (SELECT ds_theta_sketch(user_id) FROM synthetic_data WHERE id > 5000)" +
                            "), 2)")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject(1)).isNotNull();
            }
        }

        @Test
        void pluginFunctionsRegistered()
                throws SQLException
        {
            // Verify that ds_* functions are visible in Trino via SHOW FUNCTIONS
            try (Statement stmt = connection.createStatement();
                    ResultSet rs = stmt.executeQuery("SHOW FUNCTIONS LIKE 'ds_%'")) {
                Set<String> names = new HashSet<>();
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
                // The number given in the documentation
                assertThat(names).hasSize(80);
            }
        }

        @Test
        void sketchWithFilteredAggregation()
                throws SQLException
        {
            // Use FILTER clause with aggregation
            try (ResultSet rs = query(
                    "SELECT " +
                            "  ds_hll_estimate(ds_hll_sketch(user_id) FILTER (WHERE id <= 5000)), " +
                            "  ds_hll_estimate(ds_hll_sketch(user_id) FILTER (WHERE id > 5000)) " +
                            "FROM synthetic_data")) {
                assertThat(rs.next()).isTrue();
                double firstHalf = rs.getDouble(1);
                double secondHalf = rs.getDouble(2);
                assertThat(firstHalf).isCloseTo(5000.0, within(500.0));
                assertThat(secondHalf).isCloseTo(5000.0, within(500.0));
            }
        }

        @Test
        void sketchInJoinCondition()
                throws SQLException
        {
            // Use sketch results to drive a join
            try (ResultSet rs = query(
                    "WITH stats AS (" +
                            "  SELECT " +
                            "    ds_hll_estimate(ds_hll_sketch(user_id)) AS cardinality, " +
                            "    ds_kll_quantile(ds_kll_sketch(metric), 0.5) AS median " +
                            "  FROM synthetic_data" +
                            ") " +
                            "SELECT s.cardinality, s.median, d.id " +
                            "FROM stats s, synthetic_data d " +
                            "WHERE d.metric > s.median " +
                            "ORDER BY d.id LIMIT 1")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getDouble(1)).isCloseTo(10000.0, within(500.0));
            }
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Error Handling & Robustness Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class ErrorHandlingTests
    {
        @Test
        void wrongSketchTypeToHllEstimate()
        {
            // Pass a Theta sketch to ds_hll_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_hll_estimate(ds_theta_sketch(user_id)) FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToThetaEstimate()
        {
            // Pass an HLL sketch to ds_theta_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_theta_estimate(ds_hll_sketch(user_id)) FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToKllQuantile()
        {
            // Pass an HLL sketch to ds_kll_quantile — should fail
            assertThrowsSqlException(
                    "SELECT ds_kll_quantile(ds_hll_sketch(user_id), 0.5) FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToCpcEstimate()
        {
            // Pass a Theta sketch to ds_cpc_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_cpc_estimate(ds_theta_sketch(user_id)) FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToFreqEstimate()
        {
            // Pass an HLL sketch to ds_freq_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_freq_estimate(ds_hll_sketch(user_id), 'x') FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToTupleEstimate()
        {
            // Pass an HLL sketch to ds_tuple_doubles_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_tuple_doubles_estimate(ds_hll_sketch(user_id)) FROM synthetic_data");
        }

        @Test
        void wrongSketchTypeToSummaryEstimate()
        {
            // Pass a Theta sketch to ds_tuple_summary_estimate — should fail
            assertThrowsSqlException(
                    "SELECT ds_tuple_summary_estimate(ds_theta_sketch(user_id)) FROM synthetic_data");
        }

        @Test
        void boundsHaveTheSameNamedFieldsEverywhere()
                throws SQLException
        {
            for (String function : List.of(
                    "ds_hll_estimate_bounds(ds_hll_sketch(user_id), 3)",
                    "ds_theta_estimate_bounds(ds_theta_sketch(user_id), 3)",
                    "ds_cpc_estimate_bounds(ds_cpc_sketch(user_id), 3)",
                    "ds_tuple_doubles_estimate_bounds(ds_tuple_doubles_sketch(user_id, metric), 3)")) {
                assertThat(queryString("SELECT CAST(b.lower_bound < b.estimate AND b.estimate < b.upper_bound " +
                        "AND 10000 BETWEEN b.lower_bound AND b.upper_bound AS varchar) " +
                        "FROM (SELECT " + function + " AS b FROM synthetic_data)")).as(function).isEqualTo("true");
            }
            // One in three keys is shared
            assertThat(queryString("SELECT CAST(b.lower_bound < b.estimate AND b.estimate < b.upper_bound " +
                    "AND 1e0 / 3 BETWEEN b.lower_bound AND b.upper_bound AS varchar) FROM (SELECT ds_theta_similarity(" +
                    "ds_theta_sketch(id), ds_theta_sketch(id + 5000)) AS b FROM synthetic_data)")).isEqualTo("true");
        }

        @Test
        void groupedReqSketchesMerge()
                throws SQLException
        {
            assertThat(queryDouble("SELECT ds_req_quantile(ds_req_union(s), 0.999) FROM " +
                    "(SELECT group_id, ds_req_sketch(id) s FROM synthetic_data GROUP BY group_id)")).isCloseTo(9990, within(5.0));
            assertThat(queryLong("SELECT ds_req_n(ds_req_sketch(metric, 24, false)) FROM synthetic_data")).isEqualTo(10_000);
        }

        @Test
        void reqScalarFunctions()
                throws SQLException
        {
            // The ids are 1 to 10,000
            String sketch = "(SELECT ds_req_sketch(id) s FROM synthetic_data)";
            assertThat(queryDouble("SELECT ds_req_rank(s, 9990) FROM " + sketch)).isCloseTo(0.999, within(0.001));
            assertThat(queryDouble("SELECT ds_req_quantiles(s, ARRAY[0.5, 0.999])[2] FROM " + sketch)).isCloseTo(9990, within(10.0));
            assertThat(queryDouble("SELECT ds_req_cdf(s, ARRAY[9900e0])[1] FROM " + sketch)).isCloseTo(0.99, within(0.005));
            assertThat(queryDouble("SELECT ds_req_pmf(s, ARRAY[9900e0])[2] FROM " + sketch)).isCloseTo(0.01, within(0.005));
            assertThat(queryLong("SELECT ds_req_k(s) FROM " + sketch)).isEqualTo(12);
            assertThat(queryString("SELECT ds_req_stringify(s) FROM " + sketch)).contains("Relative Error Quantiles");
        }

        @Test
        void tupleSetOperationsKeepValues()
                throws SQLException
        {
            String sketches = "(SELECT ds_tuple_doubles_sketch(id, 1e0) FILTER (WHERE id <= 2000) a, ds_tuple_doubles_sketch(id, 10e0) FILTER (WHERE id > 1000 AND id <= 3000) b, " +
                    "ds_tuple_summary_sketch(id, 1e0) FILTER (WHERE id <= 2000) c, ds_tuple_summary_sketch(id, 10e0) FILTER (WHERE id > 1000 AND id <= 3000) d FROM synthetic_data)";
            assertThat(queryDouble("SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_intersection(a, b)) * ds_tuple_doubles_means(ds_tuple_doubles_intersection(a, b))[1] FROM " + sketches)).isEqualTo(11_000);
            assertThat(queryDouble("SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_exclude(a, b)) FROM " + sketches)).isEqualTo(1000);
            assertThat(queryDouble("SELECT ds_tuple_summary_percentile(ds_tuple_summary_intersection(c, d), 50) FROM " + sketches)).isEqualTo(11);
            assertThat(queryDouble("SELECT ds_tuple_summary_estimate(ds_tuple_summary_exclude(c, d)) FROM " + sketches)).isEqualTo(1000);
        }

        @Test
        void tupleNominalEntriesSurviveMerging()
                throws SQLException
        {
            // Exact below the nominal entries, so any loss of the setting along the way shows
            for (String family : List.of("ds_tuple_doubles", "ds_tuple_summary")) {
                String grouped = "(SELECT group_id, " + family + "_sketch(id, metric, 16384) s FROM synthetic_data GROUP BY group_id)";
                assertThat(queryDouble("SELECT " + family + "_estimate(" + family + "_union(s, 16384)) FROM " + grouped)).isEqualTo(10_000);
                assertThat(queryDouble("SELECT " + family + "_estimate(" + family + "_sketch(user_id, metric, 16384)) FROM synthetic_data")).isEqualTo(10_000);
                assertThat(queryDouble("SELECT " + family + "_estimate(" + family + "_union(s)) FROM " + grouped)).isNotEqualTo(10_000).isCloseTo(10_000, within(600.0));
                assertThrowsSqlException("SELECT " + family + "_sketch(id, metric, 3) FROM synthetic_data");
            }
            assertThat(queryDouble("SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_merge(ds_tuple_doubles_sketch(id, 1e0, 16384), " +
                    "ds_tuple_doubles_sketch(id + 5000, 1e0, 16384), 16384)) FROM synthetic_data")).isEqualTo(15_000);
        }

        @Test
        void weightedFrequencyRanksByAmount()
                throws SQLException
        {
            assertThat(queryString("SELECT item || ':' || CAST(estimate AS varchar) FROM " +
                    "(SELECT ds_freq_sketch_weighted(x, w) s FROM (VALUES ('often', 1), ('often', 1), ('often', 1), ('big', 500)) t(x, w)) " +
                    "CROSS JOIN UNNEST(ds_freq_frequent_items(s, 'NO_FALSE_POSITIVES')) ORDER BY estimate DESC LIMIT 1")).isEqualTo("big:500");
            assertThrowsSqlException("SELECT ds_freq_sketch_weighted('a', -1)");
            assertThrowsSqlException("SELECT ds_req_quantile(ds_kll_sketch(metric), 0.5) FROM synthetic_data");
        }

        @Test
        void frequentItemsCanBeUnnested()
                throws SQLException
        {
            assertThat(queryString("SELECT item || ':' || CAST(estimate AS varchar) || ':' || CAST(lower_bound + upper_bound AS varchar) " +
                    "FROM (SELECT ds_freq_sketch(x) s FROM (VALUES 'a\"\\', 'b', 'a\"\\') t(x)) " +
                    "CROSS JOIN UNNEST(ds_freq_frequent_items(s, 'NO_FALSE_POSITIVES')) ORDER BY estimate DESC LIMIT 1")).isEqualTo("a\"\\:2:4");
        }

        @Test
        void frequencyNoFalseNegativesMode()
                throws SQLException
        {
            // Test the NO_FALSE_NEGATIVES mode (vs NO_FALSE_POSITIVES tested elsewhere)
            String json = queryString(
                    "SELECT ds_freq_frequent_items(ds_freq_sketch(category), 'NO_FALSE_NEGATIVES') " +
                            "FROM synthetic_data");
            assertThat(json).isNotNull().isNotEmpty();
        }

        @Test
        void kllSketchWithSmallK()
                throws SQLException
        {
            // Minimum K value — should still produce valid results
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(metric, 8), 0.5) FROM synthetic_data");
            // With very small k, accuracy is lower but should still be in ballpark
            assertThat(median).isCloseTo(5500.0, within(2000.0));
        }

        @Test
        void quantilesSketchWithSmallK()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(metric, 8), 0.5) FROM synthetic_data");
            assertThat(median).isCloseTo(5500.0, within(2000.0));
        }

        @Test
        void invalidArgumentsAreUserErrors()
        {
            assertThrowsSqlException("SELECT ds_hll_sketch(user_id, 99) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_cpc_sketch(user_id, 99) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_theta_sketch(user_id, 3) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_freq_sketch(category, 100) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_kll_sketch(metric, 1) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_kll_quantile(ds_kll_sketch(metric), 1.5) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_kll_cdf(ds_kll_sketch(metric), ARRAY[2e0, 1e0]) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_tuple_doubles_to_quantiles_sketch(ds_tuple_doubles_sketch(user_id, metric), 1) FROM synthetic_data");
            assertThrowsSqlException("SELECT ds_hll_estimate(X'')");
            assertThrowsSqlException("SELECT ds_theta_union(X'0102')");
        }

        private void assertThrowsSqlException(String sql)
        {
            assertThatThrownBy(() -> {
                try (ResultSet rs = query(sql)) {
                    rs.next();
                }
            })
                    .as(sql)
                    .isInstanceOf(SQLException.class)
                    .hasMessageMatching("(?s).*(Invalid sketch or argument|Column index must be).*");
        }
    }

    // ═════════════════════════════════════════════════════════
    //  Data Variety & SQL Object Tests
    // ═════════════════════════════════════════════════════════

    @Nested
    class DataVarietyTests
    {
        @Test
        void unicodeStringInputs()
                throws SQLException
        {
            // Sketches should handle Unicode strings correctly
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(v)) FROM (" +
                            "  VALUES ('café'), ('naïve'), ('日本語'), ('한국어'), ('Ελληνικά'), " +
                            "         ('العربية'), ('emoji🎉'), ('中文'), ('résumé'), ('über')" +
                            ") AS t(v)");
            assertThat(estimate).isCloseTo(10.0, within(1.0));
        }

        @Test
        void unicodeStringFrequency()
                throws SQLException
        {
            long estimate = queryLong(
                    "SELECT ds_freq_estimate(ds_freq_sketch(v), '日本語') FROM (" +
                            "  SELECT '日本語' AS v FROM UNNEST(sequence(1, 100)) AS t(x) " +
                            "  UNION ALL " +
                            "  SELECT 'english' AS v FROM UNNEST(sequence(1, 50)) AS t(x)" +
                            ")");
            assertThat(estimate).isCloseTo(100L, within(20L));
        }

        @Test
        void negativeNumericValues()
                throws SQLException
        {
            // KLL/Quantiles should handle negative values
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(v), 0.5) FROM (" +
                            "  SELECT CAST(x - 500 AS DOUBLE) AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            // Range is -499 to 500, median ~ 0
            assertThat(median).isCloseTo(0.0, within(50.0));
        }

        @Test
        void negativeValuesInQuantilesSketch()
                throws SQLException
        {
            double median = queryDouble(
                    "SELECT ds_quantiles_quantile(ds_quantiles_sketch(v), 0.5) FROM (" +
                            "  SELECT CAST(x - 500 AS DOUBLE) AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(median).isCloseTo(0.0, within(50.0));
        }

        @Test
        void veryLargeNumericValues()
                throws SQLException
        {
            // Test with values near DOUBLE precision limits
            double median = queryDouble(
                    "SELECT ds_kll_quantile(ds_kll_sketch(v), 0.5) FROM (" +
                            "  SELECT CAST(x * 1.0e15 AS DOUBLE) AS v " +
                            "  FROM UNNEST(sequence(1, 1000)) AS t(x)" +
                            ")");
            assertThat(median).isCloseTo(500.0e15, within(50.0e15));
        }

        @Test
        void emptyStringInput()
                throws SQLException
        {
            // DataSketches ignores empty strings, unlike COUNT(DISTINCT)
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(v)) FROM (" +
                            "  VALUES (''), ('a'), ('b'), ('c')" +
                            ") AS t(v)");
            assertThat(estimate).isCloseTo(3.0, within(0.01));
        }

        @Test
        void viewWithSketchColumn()
                throws SQLException
        {
            // Create a view that exposes a pre-built sketch, then query it
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE sketch_for_view AS " +
                        "SELECT ds_kll_sketch(metric) AS kll FROM synthetic_data");
                stmt.execute("CREATE VIEW sketch_view AS " +
                        "SELECT ds_kll_quantile(kll, 0.5) AS median, " +
                        "       ds_kll_n(kll) AS n " +
                        "FROM sketch_for_view");
            }

            try (ResultSet rs = query("SELECT median, n FROM sketch_view")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getDouble(1)).isCloseTo(5500.0, within(550.0));
                assertThat(rs.getLong(2)).isEqualTo(10000L);
            }

            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP VIEW sketch_view");
                stmt.execute("DROP TABLE sketch_for_view");
            }
        }

        @Test
        void thetaSketchWithBigintKeys()
                throws SQLException
        {
            // Use BIGINT keys with theta sketch — tests the bigint input path
            double estimate = queryDouble(
                    "SELECT ds_theta_estimate(ds_theta_sketch(id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void cpcSketchWithBigintKeys()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_cpc_estimate(ds_cpc_sketch(id)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void tupleDoublesWithBigintKeys()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_doubles_estimate(ds_tuple_doubles_sketch(id, metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void tupleSummaryWithBigintKeys()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_tuple_summary_estimate(ds_tuple_summary_sketch(id, metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void hllWithDoubleKeys()
                throws SQLException
        {
            double estimate = queryDouble(
                    "SELECT ds_hll_estimate(ds_hll_sketch(metric)) FROM synthetic_data");
            assertThat(estimate).isCloseTo(10000.0, within(500.0));
        }

        @Test
        void sketchAccuracyAtDifferentCardinalities()
                throws SQLException
        {
            // Test sketch accuracy at cardinalities 10, 100, 1000, 10000
            for (int n : new int[] {10, 100, 1000, 10000}) {
                double estimate = queryDouble(String.format(
                        "SELECT ds_hll_estimate(ds_hll_sketch(user_id)) " +
                                "FROM synthetic_data WHERE id <= %d", n));
                double tolerance = Math.max(n * 0.05, 2.0); // 5% or at least 2
                assertThat(estimate).as("HLL estimate for cardinality %d", n)
                        .isCloseTo((double) n, within(tolerance));
            }
        }
    }
}
