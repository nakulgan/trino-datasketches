package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.commons.math3.stat.inference.TTest;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

import java.lang.foreign.MemorySegment;

import static io.trino.spi.type.DoubleType.DOUBLE;

public final class ArrayOfDoublesSketchScalarFunctions
{
    private ArrayOfDoublesSketchScalarFunctions() {}

    @ScalarFunction("ds_tuple_doubles_estimate")
    @Description("Gets the distinct count estimate from an ArrayOfDoubles tuple sketch")
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double tupleEstimate(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes())).getEstimate();
    }

    @ScalarFunction("ds_tuple_doubles_estimate_bounds")
    @Description("Gets the estimate with error bounds from an ArrayOfDoubles tuple sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block tupleEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        ArrayOfDoublesSketch s = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes()));
        double estimate = s.getEstimate();
        double upper = s.getUpperBound((int) numStdDevs);
        double lower = s.getLowerBound((int) numStdDevs);

        BlockBuilder builder = DOUBLE.createBlockBuilder(null, 3);
        DOUBLE.writeDouble(builder, estimate);
        DOUBLE.writeDouble(builder, lower);
        DOUBLE.writeDouble(builder, upper);
        return builder.build();
    }

    @ScalarFunction("ds_tuple_doubles_retained")
    @Description("Gets the number of retained entries in an ArrayOfDoubles tuple sketch")
    @SqlType(StandardTypes.INTEGER)
    @SqlNullable
    public static Long tupleRetained(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return (long) ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes())).getRetainedEntries();
    }

    @ScalarFunction("ds_tuple_doubles_means")
    @Description("Computes the means of the double values across all entries in the sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block tupleMeans(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        ArrayOfDoublesSketch s = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes()));
        int numValues = s.getNumValues();
        int count = s.getRetainedEntries();

        if (count == 0) {
            BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
            for (int i = 0; i < numValues; i++) {
                DOUBLE.writeDouble(builder, 0.0);
            }
            return builder.build();
        }

        double[] sums = new double[numValues];
        double[][] values = s.getValues();
        for (double[] row : values) {
            for (int j = 0; j < numValues; j++) {
                sums[j] += row[j];
            }
        }

        BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
        for (int i = 0; i < numValues; i++) {
            DOUBLE.writeDouble(builder, sums[i] / count);
        }
        return builder.build();
    }

    @ScalarFunction("ds_tuple_doubles_variances")
    @Description("Computes the variances of the double values across all entries in the sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block tupleVariances(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        ArrayOfDoublesSketch s = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes()));
        int numValues = s.getNumValues();
        int count = s.getRetainedEntries();

        if (count < 2) {
            BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
            for (int i = 0; i < numValues; i++) {
                DOUBLE.writeDouble(builder, 0.0);
            }
            return builder.build();
        }

        double[] sums = new double[numValues];
        double[] sumSq = new double[numValues];
        double[][] values = s.getValues();
        for (double[] row : values) {
            for (int j = 0; j < numValues; j++) {
                sums[j] += row[j];
                sumSq[j] += row[j] * row[j];
            }
        }

        BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
        for (int i = 0; i < numValues; i++) {
            double mean = sums[i] / count;
            double variance = (sumSq[i] / count) - (mean * mean);
            DOUBLE.writeDouble(builder, variance);
        }
        return builder.build();
    }

    @ScalarFunction("ds_tuple_doubles_ttest")
    @Description("Performs a T-test between two ArrayOfDoubles tuple sketches, returns p-values per value column")
    @SqlType("array(double)")
    @SqlNullable
    public static Block tupleTTest(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null || sketch2 == null) {
            return null;
        }
        ArrayOfDoublesSketch s1 = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch1.getBytes()));
        ArrayOfDoublesSketch s2 = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch2.getBytes()));

        if (s1.getRetainedEntries() < 2 || s2.getRetainedEntries() < 2) {
            return null;
        }

        int numValues = s1.getNumValues();
        double[][] values1 = s1.getValues();
        double[][] values2 = s2.getValues();

        TTest tTest = new TTest();
        BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
        for (int col = 0; col < numValues; col++) {
            double[] col1 = new double[values1.length];
            double[] col2 = new double[values2.length];
            for (int r = 0; r < values1.length; r++) {
                col1[r] = values1[r][col];
            }
            for (int r = 0; r < values2.length; r++) {
                col2[r] = values2[r][col];
            }
            double pValue = tTest.tTest(col1, col2);
            DOUBLE.writeDouble(builder, pValue);
        }
        return builder.build();
    }

    @ScalarFunction("ds_tuple_doubles_stringify")
    @Description("Converts an ArrayOfDoubles tuple sketch to a human-readable string")
    @SqlType(StandardTypes.VARCHAR)
    @SqlNullable
    public static Slice tupleStringify(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return Slices.utf8Slice(ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes())).toString());
    }

    @ScalarFunction("ds_tuple_doubles_merge")
    @Description("Computes the pairwise union of two ArrayOfDoubles tuple sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleMerge(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null && sketch2 == null) {
            return null;
        }
        if (sketch1 == null) {
            return sketch2;
        }
        if (sketch2 == null) {
            return sketch1;
        }
        ArrayOfDoublesSketch s1 = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch1.getBytes()));
        ArrayOfDoublesSketch s2 = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch2.getBytes()));
        ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                .setNumberOfValues(s1.getNumValues())
                .buildUnion();
        union.union(s1);
        union.union(s2);
        return Slices.wrappedBuffer(union.getResult().toByteArray());
    }

    @ScalarFunction("ds_tuple_doubles_to_quantiles_sketch")
    @Description("Converts a value column from an ArrayOfDoubles sketch into a KLL quantiles sketch")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleToQuantilesSketch(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long columnIndex)
    {
        if (sketch == null) {
            return null;
        }
        ArrayOfDoublesSketch s = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sketch.getBytes()));
        int col = (int) columnIndex;
        if (col < 0 || col >= s.getNumValues()) {
            return null;
        }

        KllDoublesSketch kll = KllDoublesSketch.newHeapInstance(200);
        double[][] values = s.getValues();
        for (double[] row : values) {
            kll.update(row[col]);
        }
        return Slices.wrappedBuffer(kll.toByteArray());
    }
}
