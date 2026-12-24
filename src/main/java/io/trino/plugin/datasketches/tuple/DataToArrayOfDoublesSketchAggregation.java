package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.thetacommon.ThetaUtil;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;
import static io.trino.spi.type.DoubleType.DOUBLE;

/**
 * Creates an ArrayOfDoubles tuple sketch from input data.
 * Each row provides a key (varchar or bigint) and one double value.
 */
@AggregationFunction("ds_tuple_doubles_sketch")
@Description("Creates an ArrayOfDoubles tuple sketch from input data with associated double values")
public final class DataToArrayOfDoublesSketchAggregation
{
    static final int DEFAULT_NOMINAL_ENTRIES = 4096;

    private DataToArrayOfDoublesSketchAggregation() {}

    @InputFunction
    public static void inputVarcharWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputVarcharWithValueAndSize(state, key, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputVarcharWithValueAndSize(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator = getOrCreate(state, nominalEntries);
        ((ArrayOfDoublesUpdatableSketch) accumulator.sketch()).update(key.getBytes(), new double[] {value});
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigintWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputBigintWithValueAndSize(state, key, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputBigintWithValueAndSize(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator = getOrCreate(state, nominalEntries);
        ((ArrayOfDoublesUpdatableSketch) accumulator.sketch()).update(key, new double[] {value});
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never after a merge
    private static UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> getOrCreate(ArrayOfDoublesSketchState state, long nominalEntries)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> current = state.getSketch();
        if (current != null) {
            return current;
        }
        return checkInput(() -> {
            int size = tableSize(nominalEntries);
            return new UnionAccumulator<>(
                    new ArrayOfDoublesUpdatableSketchBuilder()
                        .setNominalEntries(size)
                        .setNumberOfValues(1)
                        // Doubling instead of the default 8x growth uses up to 4x less memory for small and medium groups
                        .setResizeFactor(ResizeFactor.X2)
                        .build(),
                    size);
        });
    }

    /**
     * Rounds up to a power of 2, like the library does
     */
    static int tableSize(long nominalEntries)
    {
        return checkInput(() -> 1 << ThetaUtil.checkNomLongs((int) nominalEntries));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ArrayOfDoublesSketchState state,
            @AggregationState ArrayOfDoublesSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(ArrayOfDoublesSketchState state, UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(ArrayOfDoublesSketchState state, UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> other)
    {
        if (other == null) {
            return;
        }
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        int size = Math.max(current.size(), other.size());
        if (current.union() == null || size > current.size()) {
            ArrayOfDoublesSketch first = ArrayOfDoublesSketchStateSerializer.result(current);
            ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                    .setNominalEntries(size)
                    .setNumberOfValues(first.getNumValues())
                    .buildUnion();
            union.union(first);
            current.startUnion(union, size);
            current.setEntryBytes(Long.BYTES + Double.BYTES * first.getNumValues());
            current.addMergedEntries(first.getRetainedEntries());
        }
        ArrayOfDoublesSketch incoming = ArrayOfDoublesSketchStateSerializer.result(other);
        current.union().union(incoming);
        current.addMergedEntries(incoming.getRetainedEntries());
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ArrayOfDoublesSketchState state, BlockBuilder out)
    {
        ArrayOfDoublesSketchStateSerializer.output(state, out);
    }
}
