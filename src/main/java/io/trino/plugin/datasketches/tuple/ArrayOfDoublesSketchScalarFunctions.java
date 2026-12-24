package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.EstimateBounds;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.commons.math3.stat.StatUtils;
import org.apache.commons.math3.stat.inference.TTest;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesAnotB;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesIntersection;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

import java.util.Arrays;
import java.util.function.ToDoubleFunction;

import static io.trino.plugin.datasketches.EstimateBounds.estimateBounds;
import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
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
        return checkInput(() -> ArrayOfDoublesSketchStateSerializer.fromSlice(sketch).getEstimate());
    }

    @ScalarFunction("ds_tuple_doubles_estimate_bounds")
    @Description("Gets the estimate with error bounds from an ArrayOfDoubles tuple sketch")
    @SqlType(EstimateBounds.TYPE)
    @SqlNullable
    public static SqlRow tupleEstimateBounds(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch,
            @SqlType(StandardTypes.INTEGER) long numStdDevs)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ArrayOfDoublesSketch s = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch);
            double estimate = s.getEstimate();
            double upper = s.getUpperBound((int) numStdDevs);
            double lower = s.getLowerBound((int) numStdDevs);
            return estimateBounds(estimate, lower, upper);
        });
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
        return checkInput(() -> (long) ArrayOfDoublesSketchStateSerializer.fromSlice(sketch).getRetainedEntries());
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
        return checkInput(() -> {
            ArrayOfDoublesSketch s = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch);
            return columnStatistic(s, StatUtils::mean);
        });
    }

    @ScalarFunction("ds_tuple_doubles_variances")
    @Description("Computes the sample variances of the double values across all entries in the sketch")
    @SqlType("array(double)")
    @SqlNullable
    public static Block tupleVariances(@SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch)
    {
        if (sketch == null) {
            return null;
        }
        return checkInput(() -> {
            ArrayOfDoublesSketch s = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch);
            return columnStatistic(s, StatUtils::variance);
        });
    }

    private static Block columnStatistic(ArrayOfDoublesSketch sketch, ToDoubleFunction<double[]> statistic)
    {
        if (sketch.getRetainedEntries() == 0) {
            return null;
        }
        double[][] values = sketch.getValues();
        BlockBuilder builder = DOUBLE.createBlockBuilder(null, sketch.getNumValues());
        for (int i = 0; i < sketch.getNumValues(); i++) {
            DOUBLE.writeDouble(builder, statistic.applyAsDouble(column(values, i)));
        }
        return builder.build();
    }

    private static double[] column(double[][] values, int column)
    {
        return Arrays.stream(values).mapToDouble(row -> row[column]).toArray();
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
        return checkInput(() -> {
            ArrayOfDoublesSketch s1 = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch1);
            ArrayOfDoublesSketch s2 = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch2);

            if (s1.getNumValues() != s2.getNumValues()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Sketches must have the same number of values per key");
            }
            if (s1.getRetainedEntries() < 2 || s2.getRetainedEntries() < 2) {
                return null;
            }

            int numValues = s1.getNumValues();
            double[][] values1 = s1.getValues();
            double[][] values2 = s2.getValues();

            TTest tTest = new TTest();
            BlockBuilder builder = DOUBLE.createBlockBuilder(null, numValues);
            for (int col = 0; col < numValues; col++) {
                double pValue = tTest.tTest(column(values1, col), column(values2, col));
                // Undefined when neither sketch has any variance
                if (Double.isNaN(pValue)) {
                    builder.appendNull();
                }
                else {
                    DOUBLE.writeDouble(builder, pValue);
                }
            }
            return builder.build();
        });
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
        return checkInput(() -> Slices.utf8Slice(ArrayOfDoublesSketchStateSerializer.fromSlice(sketch).toString()));
    }

    @ScalarFunction("ds_tuple_doubles_merge")
    @Description("Computes the pairwise union of two ArrayOfDoubles tuple sketches")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleMerge(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        return tupleMerge(sketch1, sketch2, DataToArrayOfDoublesSketchAggregation.DEFAULT_NOMINAL_ENTRIES);
    }

    @ScalarFunction("ds_tuple_doubles_merge")
    @Description("Computes the pairwise union of two ArrayOfDoubles tuple sketches with the given nominal entries")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleMerge(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        if (sketch1 == null) {
            return sketch2;
        }
        if (sketch2 == null) {
            return sketch1;
        }
        return checkInput(() -> {
            ArrayOfDoublesSketch s1 = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch1);
            ArrayOfDoublesSketch s2 = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch2);
            ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                    .setNominalEntries(DataToArrayOfDoublesSketchAggregation.tableSize(nominalEntries))
                    .setNumberOfValues(s1.getNumValues())
                    .buildUnion();
            union.union(s1);
            union.union(s2);
            return Slices.wrappedBuffer(union.getResult().toByteArray());
        });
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
        return checkInput(() -> {
            ArrayOfDoublesSketch s = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch);
            int col = (int) columnIndex;
            if (col < 0 || col >= s.getNumValues()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Column index must be between 0 and " + (s.getNumValues() - 1) + ": " + col);
            }

            KllDoublesSketch kll = KllDoublesSketch.newHeapInstance(200);
            double[][] values = s.getValues();
            for (double[] row : values) {
                kll.update(row[col]);
            }
            return Slices.wrappedBuffer(kll.toByteArray());
        });
    }

    @ScalarFunction("ds_tuple_doubles_intersection")
    @Description("Keeps the keys present in both ArrayOfDoubles tuple sketches and adds up their values")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleIntersection(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch1,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketch2)
    {
        if (sketch1 == null || sketch2 == null) {
            return null;
        }
        return checkInput(() -> {
            ArrayOfDoublesSketch s1 = ArrayOfDoublesSketchStateSerializer.fromSlice(sketch1);
            ArrayOfDoublesIntersection intersection = new ArrayOfDoublesSetOperationBuilder()
                    .setNumberOfValues(s1.getNumValues())
                    .buildIntersection();
            intersection.intersect(s1, null);
            intersection.intersect(ArrayOfDoublesSketchStateSerializer.fromSlice(sketch2), ArrayOfDoublesSketchScalarFunctions::add);
            return Slices.wrappedBuffer(intersection.getResult().toByteArray());
        });
    }

    @ScalarFunction("ds_tuple_doubles_exclude")
    @Description("Keeps the keys of the first ArrayOfDoubles tuple sketch that are not in the second, with their values")
    @SqlType(StandardTypes.VARBINARY)
    @SqlNullable
    public static Slice tupleExclude(
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketchA,
            @SqlNullable @SqlType(StandardTypes.VARBINARY) Slice sketchB)
    {
        if (sketchA == null) {
            return null;
        }
        if (sketchB == null) {
            return sketchA;
        }
        return checkInput(() -> {
            ArrayOfDoublesSketch a = ArrayOfDoublesSketchStateSerializer.fromSlice(sketchA);
            ArrayOfDoublesAnotB aNotB = new ArrayOfDoublesSetOperationBuilder()
                    .setNumberOfValues(a.getNumValues())
                    .buildAnotB();
            aNotB.update(a, ArrayOfDoublesSketchStateSerializer.fromSlice(sketchB));
            return Slices.wrappedBuffer(aNotB.getResult().toByteArray());
        });
    }

    private static double[] add(double[] a, double[] b)
    {
        double[] sums = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            sums[i] = a[i] + b[i];
        }
        return sums;
    }
}
