package io.trino.plugin.datasketches;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.cpc.CpcSketchScalarFunctions;
import io.trino.plugin.datasketches.frequencies.FrequencySketchScalarFunctions;
import io.trino.plugin.datasketches.hll.HllSketchScalarFunctions;
import io.trino.plugin.datasketches.kll.KllDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.quantiles.DoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.theta.ThetaSketchScalarFunctions;
import io.trino.plugin.datasketches.tuple.ArrayOfDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.tuple.DoubleSummarySketchScalarFunctions;
import io.trino.spi.block.Block;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.cpc.CpcSketch;
import org.apache.datasketches.frequencies.FrequentItemsSketch;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantiles.UpdatableQuantilesDoublesSketch;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleTupleSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.DoubleType.DOUBLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

public class TestDataSketchesFunctions
{
    // === HLL Tests ===

    @Test
    public void testHllSketchEstimate()
    {
        HllSketch sketch = new HllSketch(12);
        for (int i = 0; i < 1000; i++) {
            sketch.update("item_" + i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toCompactByteArray());
        Double estimate = HllSketchScalarFunctions.hllEstimate(bytes);
        assertThat(estimate).isNotNull().isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testHllEstimateNull()
    {
        assertThat(HllSketchScalarFunctions.hllEstimate(null)).isNull();
    }

    @Test
    public void testHllEstimateBounds()
    {
        HllSketch sketch = new HllSketch(12);
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toCompactByteArray());
        Block result = HllSketchScalarFunctions.hllEstimateBounds(bytes, 2);
        assertThat(result).isNotNull();
        assertThat(result.getPositionCount()).isEqualTo(3);
        double estimate = DOUBLE.getDouble(result, 0);
        double lower = DOUBLE.getDouble(result, 1);
        double upper = DOUBLE.getDouble(result, 2);
        assertThat(estimate).isCloseTo(1000.0, within(50.0));
        assertThat(lower).isLessThanOrEqualTo(estimate);
        assertThat(upper).isGreaterThanOrEqualTo(estimate);
    }

    @Test
    public void testHllStringify()
    {
        HllSketch sketch = new HllSketch(12);
        sketch.update("test");
        Slice bytes = Slices.wrappedBuffer(sketch.toCompactByteArray());
        Slice result = HllSketchScalarFunctions.hllStringify(bytes);
        assertThat(result).isNotNull();
        assertThat(result.toStringUtf8()).contains("HLL");
    }

    @Test
    public void testHllMerge()
    {
        HllSketch sketch1 = new HllSketch(12);
        HllSketch sketch2 = new HllSketch(12);
        for (int i = 0; i < 500; i++) {
            sketch1.update("item_" + i);
        }
        for (int i = 500; i < 1000; i++) {
            sketch2.update("item_" + i);
        }
        Slice merged = HllSketchScalarFunctions.hllMerge(
                Slices.wrappedBuffer(sketch1.toCompactByteArray()),
                Slices.wrappedBuffer(sketch2.toCompactByteArray()));
        assertThat(merged).isNotNull();
        Double estimate = HllSketchScalarFunctions.hllEstimate(merged);
        assertThat(estimate).isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testHllMergeWithNulls()
    {
        assertThat(HllSketchScalarFunctions.hllMerge(null, null)).isNull();
        HllSketch sketch = new HllSketch(12);
        sketch.update("test");
        Slice bytes = Slices.wrappedBuffer(sketch.toCompactByteArray());
        assertThat(HllSketchScalarFunctions.hllMerge(bytes, null)).isEqualTo(bytes);
        assertThat(HllSketchScalarFunctions.hllMerge(null, bytes)).isEqualTo(bytes);
    }

    // === Theta Tests ===

    @Test
    public void testThetaSketchEstimate()
    {
        UpdatableThetaSketch sketch = UpdatableThetaSketch.builder()
                .setNominalEntries(4096)
                .build();
        for (int i = 0; i < 1000; i++) {
            sketch.update("item_" + i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Double estimate = ThetaSketchScalarFunctions.thetaEstimate(bytes);
        assertThat(estimate).isNotNull().isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testThetaEstimateNull()
    {
        assertThat(ThetaSketchScalarFunctions.thetaEstimate(null)).isNull();
    }

    @Test
    public void testThetaSetOperations()
    {
        UpdatableThetaSketch sketchA = UpdatableThetaSketch.builder().build();
        UpdatableThetaSketch sketchB = UpdatableThetaSketch.builder().build();
        for (int i = 0; i < 1000; i++) {
            sketchA.update("item_" + i);
        }
        for (int i = 500; i < 1500; i++) {
            sketchB.update("item_" + i);
        }
        Slice a = Slices.wrappedBuffer(sketchA.compact().toByteArray());
        Slice b = Slices.wrappedBuffer(sketchB.compact().toByteArray());

        Slice union = ThetaSketchScalarFunctions.thetaMerge(a, b);
        assertThat(ThetaSketchScalarFunctions.thetaEstimate(union))
                .isCloseTo(1500.0, within(100.0));

        Slice intersection = ThetaSketchScalarFunctions.thetaIntersection(a, b);
        assertThat(ThetaSketchScalarFunctions.thetaEstimate(intersection))
                .isCloseTo(500.0, within(100.0));

        Slice exclude = ThetaSketchScalarFunctions.thetaExclude(a, b);
        assertThat(ThetaSketchScalarFunctions.thetaEstimate(exclude))
                .isCloseTo(500.0, within(100.0));
    }

    @Test
    public void testThetaSimilarity()
    {
        UpdatableThetaSketch sketch1 = UpdatableThetaSketch.builder().build();
        UpdatableThetaSketch sketch2 = UpdatableThetaSketch.builder().build();
        for (int i = 0; i < 1000; i++) {
            sketch1.update("item_" + i);
            sketch2.update("item_" + i);
        }
        Slice s1 = Slices.wrappedBuffer(sketch1.compact().toByteArray());
        Slice s2 = Slices.wrappedBuffer(sketch2.compact().toByteArray());
        Block result = ThetaSketchScalarFunctions.thetaSimilarity(s1, s2);
        assertThat(result).isNotNull();
        assertThat(DOUBLE.getDouble(result, 1)).isCloseTo(1.0, within(0.05));
    }

    // === KLL Tests ===

    @Test
    public void testKllQuantile()
    {
        KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance(200);
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Double median = KllDoublesSketchScalarFunctions.kllQuantile(bytes, 0.5);
        assertThat(median).isNotNull().isCloseTo(500.0, within(50.0));
    }

    @Test
    public void testKllRank()
    {
        KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance(200);
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Double rank = KllDoublesSketchScalarFunctions.kllRank(bytes, 500.0);
        assertThat(rank).isNotNull().isCloseTo(0.5, within(0.05));
    }

    @Test
    public void testKllN()
    {
        KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance(200);
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        assertThat(KllDoublesSketchScalarFunctions.kllN(bytes)).isEqualTo(1000L);
    }

    @Test
    public void testKllK()
    {
        KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance(300);
        sketch.update(1.0);
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        assertThat(KllDoublesSketchScalarFunctions.kllK(bytes)).isEqualTo(300L);
    }

    @Test
    public void testKllNullHandling()
    {
        assertThat(KllDoublesSketchScalarFunctions.kllQuantile(null, 0.5)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllRank(null, 0.0)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllN(null)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllK(null)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllStringify(null)).isNull();
    }

    // === CPC Tests ===

    @Test
    public void testCpcSketchEstimate()
    {
        CpcSketch sketch = new CpcSketch(11);
        for (int i = 0; i < 1000; i++) {
            sketch.update("item_" + i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Double estimate = CpcSketchScalarFunctions.cpcEstimate(bytes);
        assertThat(estimate).isNotNull().isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testCpcEstimateNull()
    {
        assertThat(CpcSketchScalarFunctions.cpcEstimate(null)).isNull();
    }

    @Test
    public void testCpcEstimateBounds()
    {
        CpcSketch sketch = new CpcSketch(11);
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Block result = CpcSketchScalarFunctions.cpcEstimateBounds(bytes, 2);
        assertThat(result).isNotNull();
        assertThat(result.getPositionCount()).isEqualTo(3);
        double estimate = DOUBLE.getDouble(result, 0);
        double lower = DOUBLE.getDouble(result, 1);
        double upper = DOUBLE.getDouble(result, 2);
        assertThat(estimate).isCloseTo(1000.0, within(50.0));
        assertThat(lower).isLessThanOrEqualTo(estimate);
        assertThat(upper).isGreaterThanOrEqualTo(estimate);
    }

    @Test
    public void testCpcMerge()
    {
        CpcSketch sketch1 = new CpcSketch(11);
        CpcSketch sketch2 = new CpcSketch(11);
        for (int i = 0; i < 500; i++) {
            sketch1.update("item_" + i);
        }
        for (int i = 500; i < 1000; i++) {
            sketch2.update("item_" + i);
        }
        Slice merged = CpcSketchScalarFunctions.cpcMerge(
                Slices.wrappedBuffer(sketch1.toByteArray()),
                Slices.wrappedBuffer(sketch2.toByteArray()));
        assertThat(merged).isNotNull();
        Double estimate = CpcSketchScalarFunctions.cpcEstimate(merged);
        assertThat(estimate).isCloseTo(1000.0, within(50.0));
    }

    // === Classic Quantiles (DoublesSketch) Tests ===

    @Test
    public void testQuantilesSketchQuantile()
    {
        UpdatableQuantilesDoublesSketch sketch = QuantilesDoublesSketch.builder()
                .setK(128)
                .build();
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Double median = DoublesSketchScalarFunctions.quantilesQuantile(bytes, 0.5);
        assertThat(median).isNotNull().isCloseTo(500.0, within(50.0));
    }

    @Test
    public void testQuantilesSketchRank()
    {
        UpdatableQuantilesDoublesSketch sketch = QuantilesDoublesSketch.builder().build();
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        Double rank = DoublesSketchScalarFunctions.quantilesRank(bytes, 500.0);
        assertThat(rank).isNotNull().isCloseTo(0.5, within(0.05));
    }

    @Test
    public void testQuantilesSketchN()
    {
        UpdatableQuantilesDoublesSketch sketch = QuantilesDoublesSketch.builder().build();
        for (int i = 0; i < 1000; i++) {
            sketch.update(i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        assertThat(DoublesSketchScalarFunctions.quantilesN(bytes)).isEqualTo(1000L);
    }

    @Test
    public void testQuantilesSketchK()
    {
        UpdatableQuantilesDoublesSketch sketch = QuantilesDoublesSketch.builder()
                .setK(256)
                .build();
        sketch.update(1.0);
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray());
        assertThat(DoublesSketchScalarFunctions.quantilesK(bytes)).isEqualTo(256L);
    }

    @Test
    public void testQuantilesNullHandling()
    {
        assertThat(DoublesSketchScalarFunctions.quantilesQuantile(null, 0.5)).isNull();
        assertThat(DoublesSketchScalarFunctions.quantilesRank(null, 0.0)).isNull();
        assertThat(DoublesSketchScalarFunctions.quantilesN(null)).isNull();
        assertThat(DoublesSketchScalarFunctions.quantilesK(null)).isNull();
        assertThat(DoublesSketchScalarFunctions.quantilesStringify(null)).isNull();
    }

    // === Frequencies Tests ===

    @Test
    public void testFrequencySketchEstimate()
    {
        FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(64);
        for (int i = 0; i < 100; i++) {
            sketch.update("popular_item", 100);
        }
        sketch.update("rare_item");
        ArrayOfStringsSerDe serde = new ArrayOfStringsSerDe();
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray(serde));

        Long popular = FrequencySketchScalarFunctions.freqEstimate(bytes, Slices.utf8Slice("popular_item"));
        assertThat(popular).isNotNull().isGreaterThan(1000L);

        Long rare = FrequencySketchScalarFunctions.freqEstimate(bytes, Slices.utf8Slice("rare_item"));
        assertThat(rare).isNotNull().isGreaterThanOrEqualTo(0L);
    }

    @Test
    public void testFrequencySketchFrequentItems()
    {
        FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(64);
        for (int i = 0; i < 1000; i++) {
            sketch.update("hot_item", 10);
        }
        for (int i = 0; i < 100; i++) {
            sketch.update("cold_item_" + i);
        }
        ArrayOfStringsSerDe serde = new ArrayOfStringsSerDe();
        Slice bytes = Slices.wrappedBuffer(sketch.toByteArray(serde));

        Slice result = FrequencySketchScalarFunctions.freqFrequentItems(
                bytes, Slices.utf8Slice("NO_FALSE_POSITIVES"));
        assertThat(result).isNotNull();
        String json = result.toStringUtf8();
        assertThat(json).contains("hot_item");
    }

    @Test
    public void testFrequencyNullHandling()
    {
        assertThat(FrequencySketchScalarFunctions.freqEstimate(null, Slices.utf8Slice("x"))).isNull();
        assertThat(FrequencySketchScalarFunctions.freqStringify(null)).isNull();
        assertThat(FrequencySketchScalarFunctions.freqFrequentItems(null, Slices.utf8Slice("NO_FALSE_POSITIVES"))).isNull();
    }

    // === Tuple (ArrayOfDoubles) Tests ===

    @Test
    public void testTupleDoublesEstimate()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1)
                .build();
        for (int i = 0; i < 1000; i++) {
            sketch.update("key_" + i, new double[] {i * 1.0});
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Double estimate = ArrayOfDoublesSketchScalarFunctions.tupleEstimate(bytes);
        assertThat(estimate).isNotNull().isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testTupleDoublesMeans()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(2)
                .build();
        for (int i = 0; i < 100; i++) {
            sketch.update("key_" + i, new double[] {10.0, 20.0});
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Block means = ArrayOfDoublesSketchScalarFunctions.tupleMeans(bytes);
        assertThat(means).isNotNull();
        assertThat(means.getPositionCount()).isEqualTo(2);
        assertThat(DOUBLE.getDouble(means, 0)).isCloseTo(10.0, within(0.01));
        assertThat(DOUBLE.getDouble(means, 1)).isCloseTo(20.0, within(0.01));
    }

    @Test
    public void testTupleDoublesVariances()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1)
                .build();
        for (int i = 0; i < 100; i++) {
            sketch.update("key_" + i, new double[] {10.0});
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Block variances = ArrayOfDoublesSketchScalarFunctions.tupleVariances(bytes);
        assertThat(variances).isNotNull();
        assertThat(variances.getPositionCount()).isEqualTo(1);
        // All values are 10.0, so variance should be 0.0
        assertThat(DOUBLE.getDouble(variances, 0)).isCloseTo(0.0, within(0.01));
    }

    @Test
    public void testTupleDoublesTTest()
    {
        ArrayOfDoublesUpdatableSketch sketch1 = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1).build();
        ArrayOfDoublesUpdatableSketch sketch2 = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1).build();
        // Same distribution => high p-value
        for (int i = 0; i < 100; i++) {
            sketch1.update("key_a_" + i, new double[] {10.0 + i * 0.1});
            sketch2.update("key_b_" + i, new double[] {10.0 + i * 0.1});
        }
        Block result = ArrayOfDoublesSketchScalarFunctions.tupleTTest(
                Slices.wrappedBuffer(sketch1.compact().toByteArray()),
                Slices.wrappedBuffer(sketch2.compact().toByteArray()));
        assertThat(result).isNotNull();
        assertThat(result.getPositionCount()).isEqualTo(1);
        // p-value should be high (not significant) since distributions are similar
        assertThat(DOUBLE.getDouble(result, 0)).isGreaterThan(0.05);
    }

    @Test
    public void testTupleDoublesNullHandling()
    {
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleMeans(null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleVariances(null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleRetained(null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleStringify(null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleMerge(null, null)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleTTest(null, null)).isNull();
    }

    @Test
    public void testTupleDoublesMerge()
    {
        ArrayOfDoublesUpdatableSketch sketch1 = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1).build();
        ArrayOfDoublesUpdatableSketch sketch2 = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1).build();
        for (int i = 0; i < 500; i++) {
            sketch1.update("key_" + i, new double[] {1.0});
        }
        for (int i = 500; i < 1000; i++) {
            sketch2.update("key_" + i, new double[] {1.0});
        }
        Slice merged = ArrayOfDoublesSketchScalarFunctions.tupleMerge(
                Slices.wrappedBuffer(sketch1.compact().toByteArray()),
                Slices.wrappedBuffer(sketch2.compact().toByteArray()));
        assertThat(merged).isNotNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(merged))
                .isCloseTo(1000.0, within(50.0));
    }

    // === DoubleSummary Tuple Tests ===

    @Test
    public void testDoubleSummaryEstimate()
    {
        DoubleTupleSketch sketch = new DoubleTupleSketch(12, DoubleSummary.Mode.Sum);
        for (int i = 0; i < 1000; i++) {
            sketch.update("key_" + i, 1.0);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Double estimate = DoubleSummarySketchScalarFunctions.summaryEstimate(bytes);
        assertThat(estimate).isNotNull().isCloseTo(1000.0, within(50.0));
    }

    @Test
    public void testDoubleSummaryPercentile()
    {
        DoubleTupleSketch sketch = new DoubleTupleSketch(12, DoubleSummary.Mode.Sum);
        for (int i = 0; i < 100; i++) {
            sketch.update("key_" + i, (double) i);
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Double p50 = DoubleSummarySketchScalarFunctions.summaryPercentile(bytes, 50.0);
        assertThat(p50).isNotNull().isCloseTo(50.0, within(10.0));
    }

    @Test
    public void testDoubleSummaryNullHandling()
    {
        assertThat(DoubleSummarySketchScalarFunctions.summaryEstimate(null)).isNull();
        assertThat(DoubleSummarySketchScalarFunctions.summaryPercentile(null, 50.0)).isNull();
        assertThat(DoubleSummarySketchScalarFunctions.summaryStringify(null)).isNull();
    }

    // === Cross-sketch conversion ===

    @Test
    public void testTupleDoublesToQuantilesSketch()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNumberOfValues(1)
                .build();
        for (int i = 0; i < 100; i++) {
            sketch.update("key_" + i, new double[] {i * 1.0});
        }
        Slice tupleBytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        Slice kllBytes = ArrayOfDoublesSketchScalarFunctions.tupleToQuantilesSketch(tupleBytes, 0);
        assertThat(kllBytes).isNotNull();
        // Use it with KLL functions
        Double median = KllDoublesSketchScalarFunctions.kllQuantile(kllBytes, 0.5);
        assertThat(median).isNotNull().isCloseTo(50.0, within(10.0));
    }

    // === Plugin Tests ===

    @Test
    public void testPluginRegistration()
    {
        DataSketchesPlugin plugin = new DataSketchesPlugin();
        assertThat(plugin.getFunctions()).hasSize(25);
    }
}
