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
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;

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
    private static final int DEFAULT_NOMINAL_ENTRIES = 4096;
    static final ArrayOfDoublesSketchStateSerializer SERIALIZER = new ArrayOfDoublesSketchStateSerializer();

    private DataToArrayOfDoublesSketchAggregation() {}

    @InputFunction
    public static void inputVarcharWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator = getOrCreate(state);
        ((ArrayOfDoublesUpdatableSketch) accumulator.sketch()).update(key.getBytes(), new double[] {value});
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigintWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator = getOrCreate(state);
        ((ArrayOfDoublesUpdatableSketch) accumulator.sketch()).update(key, new double[] {value});
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never after a merge
    private static UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> getOrCreate(ArrayOfDoublesSketchState state)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> current = state.getSketch();
        return current != null ? current : accumulator(new ArrayOfDoublesUpdatableSketchBuilder()
                .setNominalEntries(DEFAULT_NOMINAL_ENTRIES)
                .setNumberOfValues(1)
                // Doubling instead of the default 8x growth uses up to 4x less memory for small and medium groups
                .setResizeFactor(ResizeFactor.X2)
                .build());
    }

    static UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator(ArrayOfDoublesSketch sketch)
    {
        return new UnionAccumulator<>(sketch, DEFAULT_NOMINAL_ENTRIES);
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
        if (current.union() == null) {
            ArrayOfDoublesSketch first = current.sketch();
            ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                    .setNominalEntries(current.size())
                    .setNumberOfValues(current.sketch().getNumValues())
                    .buildUnion();
            union.union(first);
            current.startUnion(union, current.size());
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
        SERIALIZER.serialize(state, out);
    }
}
