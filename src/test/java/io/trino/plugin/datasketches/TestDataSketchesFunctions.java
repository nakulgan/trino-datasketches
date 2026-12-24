package io.trino.plugin.datasketches;

import com.sun.management.ThreadMXBean;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.cpc.CpcSketchScalarFunctions;
import io.trino.plugin.datasketches.frequencies.DataToWeightedFrequencyStringsSketchAggregation;
import io.trino.plugin.datasketches.frequencies.FrequencySketchScalarFunctions;
import io.trino.plugin.datasketches.frequencies.FrequencyStringsSketchState;
import io.trino.plugin.datasketches.frequencies.FrequencyStringsSketchStateFactory;
import io.trino.plugin.datasketches.frequencies.UnionFrequencyStringsSketchAggregation;
import io.trino.plugin.datasketches.hll.DataToHllSketchAggregation;
import io.trino.plugin.datasketches.hll.HllSketchScalarFunctions;
import io.trino.plugin.datasketches.hll.HllSketchState;
import io.trino.plugin.datasketches.hll.HllSketchStateFactory;
import io.trino.plugin.datasketches.hll.UnionHllSketchAggregation;
import io.trino.plugin.datasketches.kll.KllDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.quantiles.DoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.req.DataToReqSketchAggregation;
import io.trino.plugin.datasketches.req.ReqSketchScalarFunctions;
import io.trino.plugin.datasketches.req.ReqSketchState;
import io.trino.plugin.datasketches.req.ReqSketchStateFactory;
import io.trino.plugin.datasketches.req.UnionReqSketchAggregation;
import io.trino.plugin.datasketches.theta.DataToThetaSketchAggregation;
import io.trino.plugin.datasketches.theta.ThetaSketchScalarFunctions;
import io.trino.plugin.datasketches.theta.ThetaSketchState;
import io.trino.plugin.datasketches.theta.ThetaSketchStateFactory;
import io.trino.plugin.datasketches.theta.ThetaSketchStateSerializer;
import io.trino.plugin.datasketches.tuple.ArrayOfDoublesSketchScalarFunctions;
import io.trino.plugin.datasketches.tuple.DoubleSummarySketchScalarFunctions;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.GroupedAccumulatorState;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.cpc.CpcSketch;
import org.apache.datasketches.frequencies.FrequentItemsSketch;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantiles.UpdatableQuantilesDoublesSketch;
import org.apache.datasketches.req.ReqSketch;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleTupleSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
        SqlRow result = HllSketchScalarFunctions.hllEstimateBounds(bytes, 2);
        assertThat(result).isNotNull();
        assertThat(result.getFieldCount()).isEqualTo(3);
        double estimate = DOUBLE.getDouble(result.getRawFieldBlock(0), result.getRawIndex());
        double lower = DOUBLE.getDouble(result.getRawFieldBlock(1), result.getRawIndex());
        double upper = DOUBLE.getDouble(result.getRawFieldBlock(2), result.getRawIndex());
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
        SqlRow result = ThetaSketchScalarFunctions.thetaSimilarity(s1, s2);
        assertThat(DOUBLE.getDouble(result.getRawFieldBlock(0), result.getRawIndex())).isCloseTo(1.0, within(0.05));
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
        SqlRow result = CpcSketchScalarFunctions.cpcEstimateBounds(bytes, 2);
        assertThat(result).isNotNull();
        assertThat(result.getFieldCount()).isEqualTo(3);
        double estimate = DOUBLE.getDouble(result.getRawFieldBlock(0), result.getRawIndex());
        double lower = DOUBLE.getDouble(result.getRawFieldBlock(1), result.getRawIndex());
        double upper = DOUBLE.getDouble(result.getRawFieldBlock(2), result.getRawIndex());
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

        Block result = FrequencySketchScalarFunctions.freqFrequentItems(
                bytes, Slices.utf8Slice("NO_FALSE_POSITIVES"));
        SqlRow first = ((RowBlock) result).getRow(0);
        assertThat(VARCHAR.getSlice(first.getRawFieldBlock(0), first.getRawIndex()).toStringUtf8()).isEqualTo("hot_item");
        assertThat(BIGINT.getLong(first.getRawFieldBlock(1), first.getRawIndex())).isGreaterThanOrEqualTo(10_000);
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
        assertThat(plugin.getFunctions()).hasSize(29);
    }

    // === Accumulator state and regression tests ===

    @Test
    public void testGroupedStateTracksGroupsAndMemory()
    {
        HllSketchState state = new HllSketchStateFactory().createGroupedState();
        GroupedAccumulatorState grouped = (GroupedAccumulatorState) state;
        int groups = 5000;
        grouped.ensureCapacity(groups);
        long empty = state.getEstimatedSize();
        for (int group = 0; group < groups; group++) {
            grouped.setGroupId(group);
            DataToHllSketchAggregation.inputBigint(state, group);
        }
        long small = state.getEstimatedSize();
        assertThat(small).isGreaterThan(empty);

        grouped.setGroupId(42);
        for (int i = 0; i < 100_000; i++) {
            DataToHllSketchAggregation.inputBigint(state, i);
        }
        // one group grew from a tiny list to a full HLL array
        assertThat(state.getEstimatedSize() - small).isBetween(1_000L, 10_000L);
        assertThat(state.getSketch().sketch().getEstimate()).isCloseTo(100_000, within(5_000.0));
        grouped.setGroupId(43);
        assertThat(state.getSketch().sketch().getEstimate()).isCloseTo(1, within(0.01));

        for (int group = 0; group < groups; group++) {
            grouped.setGroupId(group);
            state.setSketch(null);
        }
        assertThat(state.getEstimatedSize()).isEqualTo(empty);
    }

    @Test
    public void testThetaCombineKeepsRequestedPrecision()
    {
        ThetaSketchStateFactory factory = new ThetaSketchStateFactory();
        ThetaSketchStateSerializer serializer = new ThetaSketchStateSerializer();
        ThetaSketchState result = factory.createSingleState();
        for (int part = 0; part < 4; part++) {
            ThetaSketchState partial = factory.createSingleState();
            for (int i = 0; i < 2500; i++) {
                DataToThetaSketchAggregation.inputBigintWithSize(partial, part * 2500L + i, 16384);
            }
            BlockBuilder builder = VARBINARY.createBlockBuilder(null, 1);
            serializer.serialize(partial, builder);
            ThetaSketchState intermediate = factory.createSingleState();
            serializer.deserialize(builder.build(), 0, intermediate);
            DataToThetaSketchAggregation.combine(result, intermediate);
        }
        // exact below 16384 entries; the old 4096-entry union could only estimate this
        assertThat(result.getSketch().union().getResult().getEstimate()).isEqualTo(10_000.0);
    }

    @Test
    public void testHllUnionGrowsToLargerInput()
    {
        // A small lgK=8 sketch arriving first must not cap the precision of a later lgK=14 one
        HllSketch large = new HllSketch(14);
        for (int i = 0; i < 100_000; i++) {
            large.update(i);
        }
        HllSketchState state = new HllSketchStateFactory().createSingleState();
        for (HllSketch sketch : List.of(smallHll(1), smallHll(2), large)) {
            UnionHllSketchAggregation.inputWithK(state, Slices.wrappedBuffer(sketch.toCompactByteArray()), 8);
        }
        assertThat(state.getSketch().union().getResult().getLgConfigK()).isEqualTo(14);
        assertThat(state.getSketch().union().getEstimate()).isCloseTo(100_000, within(3_000.0));
    }

    private static HllSketch smallHll(long value)
    {
        HllSketch sketch = new HllSketch(8);
        sketch.update(value);
        return sketch;
    }

    @Test
    public void testUtf8BytesHashLikeStrings()
    {
        // Values are hashed from raw UTF-8; must match sketches built from Java strings
        HllSketch strings = new HllSketch(12);
        HllSketchState state = new HllSketchStateFactory().createSingleState();
        for (int i = 0; i < 500; i++) {
            strings.update("é中😀" + i);
            DataToHllSketchAggregation.inputVarchar(state, Slices.utf8Slice("é中😀" + i));
        }
        assertThat(state.getSketch().sketch().toCompactByteArray()).isEqualTo(strings.toCompactByteArray());
    }

    @Test
    public void testBadInputIsUserError()
    {
        Slice garbage = Slices.wrappedBuffer(new byte[] {1, 2, 3});
        Slice kll = Slices.wrappedBuffer(kllOf(1, 2, 3).toByteArray());
        Slice theta = Slices.wrappedBuffer(UpdatableThetaSketch.builder().build().compact().toByteArray());
        List<ThrowingCallable> calls = List.of(
                () -> CpcSketchScalarFunctions.cpcEstimate(theta),
                () -> HllSketchScalarFunctions.hllEstimate(garbage),
                () -> CpcSketchScalarFunctions.cpcEstimate(garbage),
                () -> ThetaSketchScalarFunctions.thetaEstimate(garbage),
                () -> KllDoublesSketchScalarFunctions.kllN(garbage),
                () -> DoublesSketchScalarFunctions.quantilesN(garbage),
                () -> FrequencySketchScalarFunctions.freqStringify(garbage),
                () -> ArrayOfDoublesSketchScalarFunctions.tupleEstimate(garbage),
                () -> DoubleSummarySketchScalarFunctions.summaryEstimate(garbage),
                () -> KllDoublesSketchScalarFunctions.kllQuantile(kll, 1.5),
                () -> DoubleSummarySketchScalarFunctions.summaryPercentile(garbage, 101));
        for (ThrowingCallable call : calls) {
            assertThatThrownBy(call)
                    .isInstanceOfSatisfying(TrinoException.class, e ->
                            assertThat(e.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode()));
        }
    }

    @Test
    public void testEmptySketchesReturnNull()
    {
        Slice kll = Slices.wrappedBuffer(kllOf().toByteArray());
        assertThat(KllDoublesSketchScalarFunctions.kllQuantile(kll, 0.5)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllRank(kll, 1)).isNull();
        assertThat(KllDoublesSketchScalarFunctions.kllN(kll)).isZero();
        Slice quantiles = Slices.wrappedBuffer(QuantilesDoublesSketch.builder().build().toByteArray());
        assertThat(DoublesSketchScalarFunctions.quantilesQuantile(quantiles, 0.5)).isNull();
        Slice tuple = Slices.wrappedBuffer(new ArrayOfDoublesUpdatableSketchBuilder().build().compact().toByteArray());
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleMeans(tuple)).isNull();
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleVariances(tuple)).isNull();
    }

    @Test
    public void testVarianceIsSampleVarianceAndNumericallyStable()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder().build();
        for (int i = 0; i < 4; i++) {
            // mean of squares minus square of mean loses all significant digits at this magnitude
            sketch.update(i, new double[] {1e9 + i});
        }
        Block variances = ArrayOfDoublesSketchScalarFunctions.tupleVariances(
                Slices.wrappedBuffer(sketch.compact().toByteArray()));
        assertThat(DOUBLE.getDouble(variances, 0)).isCloseTo(5.0 / 3, within(1e-6));
    }

    private static KllDoublesSketch kllOf(double... values)
    {
        KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance();
        for (double value : values) {
            sketch.update(value);
        }
        return sketch;
    }

    @Test
    public void testCorruptSketchesFailCleanly()
    {
        HllSketch hll = new HllSketch(12);
        UpdatableThetaSketch theta = UpdatableThetaSketch.builder().build();
        CpcSketch cpc = new CpcSketch(11);
        KllDoublesSketch kll = KllDoublesSketch.newHeapInstance();
        UpdatableQuantilesDoublesSketch quantiles = QuantilesDoublesSketch.builder().build();
        FrequentItemsSketch<String> frequencies = new FrequentItemsSketch<>(64);
        ArrayOfDoublesUpdatableSketch doubles = new ArrayOfDoublesUpdatableSketchBuilder().build();
        DoubleTupleSketch summary = new DoubleTupleSketch(12, DoubleSummary.Mode.Sum);
        for (int i = 0; i < 20_000; i++) {
            hll.update(i);
            theta.update(i);
            cpc.update(i);
            kll.update(i);
            quantiles.update(i);
            frequencies.update("item" + i % 90);
            doubles.update(i, new double[] {i});
            summary.update(i, (double) i);
        }
        assertCorruptionIsContained(hll.toCompactByteArray(), s -> HllSketchScalarFunctions.hllMerge(s, s));
        assertCorruptionIsContained(theta.compact().toByteArray(), s -> ThetaSketchScalarFunctions.thetaMerge(s, s));
        assertCorruptionIsContained(theta.compact().toByteArrayCompressed(), s -> ThetaSketchScalarFunctions.thetaMerge(s, s));
        assertCorruptionIsContained(theta.toByteArray(), s -> ThetaSketchScalarFunctions.thetaMerge(s, s));
        assertCorruptionIsContained(cpc.toByteArray(), s -> CpcSketchScalarFunctions.cpcMerge(s, s));
        assertCorruptionIsContained(kll.toByteArray(), s -> KllDoublesSketchScalarFunctions.kllQuantile(s, 0.5));
        assertCorruptionIsContained(quantiles.toByteArray(), s -> DoublesSketchScalarFunctions.quantilesQuantile(s, 0.5));
        assertCorruptionIsContained(frequencies.toByteArray(new ArrayOfStringsSerDe()),
                s -> FrequencySketchScalarFunctions.freqFrequentItems(s, Slices.utf8Slice("NO_FALSE_POSITIVES")));
        assertCorruptionIsContained(doubles.compact().toByteArray(), s -> ArrayOfDoublesSketchScalarFunctions.tupleMerge(s, s));
        assertCorruptionIsContained(doubles.toByteArray(), s -> ArrayOfDoublesSketchScalarFunctions.tupleMerge(s, s));
        ReqSketch req = ReqSketch.builder().build();
        for (int i = 0; i < 20_000; i++) {
            req.update(i);
        }
        assertCorruptionIsContained(req.toByteArray(), s -> {
            ReqSketchScalarFunctions.reqQuantile(s, 0.5);
            ReqSketchState state = new ReqSketchStateFactory().createSingleState();
            UnionReqSketchAggregation.input(state, s);
            UnionReqSketchAggregation.input(state, s);
        });
        assertCorruptionIsContained(doubles.compact().toByteArray(), s -> ArrayOfDoublesSketchScalarFunctions.tupleIntersection(s, s));
        assertCorruptionIsContained(doubles.compact().toByteArray(), s -> ArrayOfDoublesSketchScalarFunctions.tupleExclude(s, s));
        assertCorruptionIsContained(summary.compact().toByteArray(), s -> DoubleSummarySketchScalarFunctions.summaryIntersection(s, s));
        assertCorruptionIsContained(summary.compact().toByteArray(), s -> DoubleSummarySketchScalarFunctions.summaryExclude(s, s));
        assertCorruptionIsContained(summary.compact().toByteArray(), s -> DoubleSummarySketchScalarFunctions.summaryPercentile(s, 50));
    }

    /**
     * Corrupt bytes may decode to a wrong answer, but must never allocate wildly (one
     * OutOfMemoryError kills a Trino worker) or fail with anything but a user error.
     */
    private static void assertCorruptionIsContained(byte[] valid, Consumer<Slice> function)
    {
        function.accept(Slices.wrappedBuffer(valid));
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        Random random = new Random(42);
        for (int i = 0; i < 3000; i++) {
            byte[] corrupt = i % 3 == 0 ? Arrays.copyOf(valid, random.nextInt(valid.length)) : valid.clone();
            for (int flips = random.nextInt(3); flips >= 0 && corrupt.length > 0; flips--) {
                int range = i % 2 == 0 ? Math.min(40, corrupt.length) : corrupt.length;
                corrupt[random.nextInt(range)] = (byte) random.nextInt();
            }
            long before = threads.getCurrentThreadAllocatedBytes();
            try {
                function.accept(Slices.wrappedBuffer(corrupt));
            }
            catch (TrinoException e) {
                assertThat(e.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode());
            }
            assertThat(threads.getCurrentThreadAllocatedBytes() - before).isLessThan(64_000_000);
        }
    }

    @Test
    public void testFrequencyMergeKeepsLargerMap()
    {
        for (int[] mapSizes : new int[][] {{8, 1024}, {1024, 8}}) {
            FrequencyStringsSketchState state = new FrequencyStringsSketchStateFactory().createSingleState();
            for (int mapSize : mapSizes) {
                FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(mapSize);
                for (int i = 0; i < 500; i++) {
                    sketch.update("item" + i % (mapSize / 4));
                }
                UnionFrequencyStringsSketchAggregation.input(state, Slices.wrappedBuffer(sketch.toByteArray(new ArrayOfStringsSerDe())));
            }
            assertThat(state.getSketch().sketch().getMaximumMapCapacity()).isEqualTo(768);
            assertThat(state.getSketch().sketch().getMaximumError()).isZero();
        }
    }

    @Test
    public void testTTestWithoutVarianceIsNull()
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder().build();
        for (int i = 0; i < 10; i++) {
            sketch.update(i, new double[] {1});
        }
        Slice bytes = Slices.wrappedBuffer(sketch.compact().toByteArray());
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleTTest(bytes, bytes).isNull(0)).isTrue();
        assertThatThrownBy(() -> ArrayOfDoublesSketchScalarFunctions.tupleToQuantilesSketch(bytes, 1)).isInstanceOf(TrinoException.class);
    }

    @Test
    public void testReqTailAccuracyAfterMerging()
    {
        ReqSketchState merged = new ReqSketchStateFactory().createSingleState();
        int n = 200_000;
        for (int part = 0; part < 4; part++) {
            ReqSketchState state = new ReqSketchStateFactory().createSingleState();
            for (int i = part; i < n; i += 4) {
                DataToReqSketchAggregation.input(state, i);
            }
            BlockBuilder out = VARBINARY.createBlockBuilder(null, 1);
            DataToReqSketchAggregation.output(state, out);
            UnionReqSketchAggregation.input(merged, VARBINARY.getSlice(out.build(), 0));
        }
        Slice sketch = Slices.wrappedBuffer(merged.getSketch().toByteArray());
        assertThat(ReqSketchScalarFunctions.reqN(sketch)).isEqualTo(n);
        assertThat(ReqSketchScalarFunctions.reqK(sketch)).isEqualTo(12);
        assertThat(ReqSketchScalarFunctions.reqQuantile(sketch, 0.999)).isCloseTo(0.999 * n, within(0.0003 * n));
        assertThat(ReqSketchScalarFunctions.reqRank(sketch, 0.9999 * n)).isCloseTo(0.9999, within(0.00005));
        assertThat(ReqSketchScalarFunctions.reqQuantile(sketch, 1)).isEqualTo(n - 1);
        assertThat(ReqSketchScalarFunctions.reqQuantile(Slices.wrappedBuffer(ReqSketch.builder().build().toByteArray()), 0.5)).isNull();
    }

    @Test
    public void testReqRejectsBadInput()
    {
        assertThatThrownBy(() -> ReqSketchScalarFunctions.reqN(Slices.wrappedBuffer(new HllSketch(12).toCompactByteArray()))).isInstanceOf(TrinoException.class);
        assertThatThrownBy(() -> DataToReqSketchAggregation.inputWithK(new ReqSketchStateFactory().createSingleState(), 1, 5)).isInstanceOf(TrinoException.class);
        ReqSketchState high = new ReqSketchStateFactory().createSingleState();
        ReqSketchState low = new ReqSketchStateFactory().createSingleState();
        DataToReqSketchAggregation.inputWithKAndAccuracy(high, 1, 12, true);
        DataToReqSketchAggregation.inputWithKAndAccuracy(low, 1, 12, false);
        assertThatThrownBy(() -> DataToReqSketchAggregation.combine(high, low)).isInstanceOf(TrinoException.class);
        // Every K and size the library produces must pass validation
        for (int k : new int[] {4, 6, 12, 50, 1024}) {
            ReqSketch sketch = ReqSketch.builder().setK(k).build();
            for (int i = 0; i < 300_000; i++) {
                if (i < 5 || i % 37_777 == 0) {
                    assertThat(ReqSketchScalarFunctions.reqN(Slices.wrappedBuffer(sketch.toByteArray()))).isEqualTo(i);
                }
                sketch.update(i);
            }
        }
    }

    @Test
    public void testTupleSetOperations()
    {
        Slice a = tupleDoubles(0, 100, 1);
        Slice b = tupleDoubles(50, 150, 10);
        Slice both = ArrayOfDoublesSketchScalarFunctions.tupleIntersection(a, b);
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(both)).isEqualTo(50);
        assertThat(DOUBLE.getDouble(ArrayOfDoublesSketchScalarFunctions.tupleMeans(both), 0)).isEqualTo(11);
        Slice onlyA = ArrayOfDoublesSketchScalarFunctions.tupleExclude(a, b);
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(onlyA)).isEqualTo(50);
        // The documented way to keep the values of the first sketch only
        Slice bothWithValuesOfA = ArrayOfDoublesSketchScalarFunctions.tupleExclude(a, onlyA);
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(bothWithValuesOfA)).isEqualTo(50);
        assertThat(DOUBLE.getDouble(ArrayOfDoublesSketchScalarFunctions.tupleMeans(bothWithValuesOfA), 0)).isEqualTo(1);

        Slice empty = Slices.wrappedBuffer(new ArrayOfDoublesUpdatableSketchBuilder().build().compact().toByteArray());
        for (Slice nothing : List.of(
                ArrayOfDoublesSketchScalarFunctions.tupleIntersection(a, empty),
                ArrayOfDoublesSketchScalarFunctions.tupleIntersection(empty, a),
                ArrayOfDoublesSketchScalarFunctions.tupleIntersection(a, tupleDoubles(500, 600, 1)),
                ArrayOfDoublesSketchScalarFunctions.tupleExclude(empty, a),
                ArrayOfDoublesSketchScalarFunctions.tupleExclude(a, a))) {
            assertThat(ArrayOfDoublesSketchScalarFunctions.tupleEstimate(nothing)).isZero();
            assertThat(ArrayOfDoublesSketchScalarFunctions.tupleMeans(nothing)).isNull();
        }
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleExclude(a, null)).isEqualTo(a);
        assertThat(ArrayOfDoublesSketchScalarFunctions.tupleIntersection(a, null)).isNull();

        Slice c = tupleSummary(0, 100, 1);
        Slice d = tupleSummary(50, 150, 10);
        assertThat(DoubleSummarySketchScalarFunctions.summaryEstimate(DoubleSummarySketchScalarFunctions.summaryIntersection(c, d))).isEqualTo(50);
        assertThat(DoubleSummarySketchScalarFunctions.summaryPercentile(DoubleSummarySketchScalarFunctions.summaryIntersection(c, d), 50)).isEqualTo(11);
        assertThat(DoubleSummarySketchScalarFunctions.summaryEstimate(DoubleSummarySketchScalarFunctions.summaryExclude(c, d))).isEqualTo(50);
        assertThat(DoubleSummarySketchScalarFunctions.summaryPercentile(DoubleSummarySketchScalarFunctions.summaryExclude(c, d), 50)).isEqualTo(1);
        assertThat(DoubleSummarySketchScalarFunctions.summaryEstimate(DoubleSummarySketchScalarFunctions.summaryExclude(c, c))).isZero();
        assertThat(DoubleSummarySketchScalarFunctions.summaryEstimate(DoubleSummarySketchScalarFunctions.summaryIntersection(c, tupleSummary(500, 600, 1)))).isZero();
    }

    private static Slice tupleDoubles(int from, int to, double value)
    {
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder().build();
        for (int i = from; i < to; i++) {
            sketch.update(i, new double[] {value});
        }
        return Slices.wrappedBuffer(sketch.compact().toByteArray());
    }

    private static Slice tupleSummary(int from, int to, double value)
    {
        DoubleTupleSketch sketch = new DoubleTupleSketch(12, DoubleSummary.Mode.Sum);
        for (int i = from; i < to; i++) {
            sketch.update(i, value);
        }
        return Slices.wrappedBuffer(sketch.compact().toByteArray());
    }

    @Test
    public void testWeightedFrequency()
    {
        FrequencyStringsSketchState state = new FrequencyStringsSketchStateFactory().createSingleState();
        DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("a"), 100);
        DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("b"), 7);
        DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("a"), 50);
        DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("c"), 0);
        assertThat(state.getSketch().sketch().getEstimate("a")).isEqualTo(150);
        assertThat(state.getSketch().sketch().getEstimate("b")).isEqualTo(7);
        assertThat(state.getSketch().sketch().getStreamLength()).isEqualTo(157);
        assertThatThrownBy(() -> DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("a"), -1)).isInstanceOf(TrinoException.class);
        assertThatThrownBy(() -> DataToWeightedFrequencyStringsSketchAggregation.input(state, Slices.utf8Slice("a"), Long.MAX_VALUE)).isInstanceOf(TrinoException.class);
    }
}
