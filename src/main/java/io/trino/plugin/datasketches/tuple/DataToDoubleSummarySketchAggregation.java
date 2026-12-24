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
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleUnion;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummarySetOperations;
import org.apache.datasketches.tuple.adouble.DoubleTupleSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;
import static io.trino.plugin.datasketches.tuple.DataToArrayOfDoublesSketchAggregation.tableSize;

@AggregationFunction("ds_tuple_summary_sketch")
@Description("Creates a DoubleSummary tuple sketch from input data with a single double value per key (default: Sum mode)")
public final class DataToDoubleSummarySketchAggregation
{
    static final int DEFAULT_NOMINAL_ENTRIES = 4096;

    private DataToDoubleSummarySketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputVarcharAndSize(state, key, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputVarcharAndSize(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = getOrCreate(state, nominalEntries);
        ((DoubleTupleSketch) accumulator.sketch()).update(key.toStringUtf8(), value);
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputBigintAndSize(state, key, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputBigintAndSize(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = getOrCreate(state, nominalEntries);
        ((DoubleTupleSketch) accumulator.sketch()).update(key, value);
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never after a merge
    private static UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> getOrCreate(DoubleSummarySketchState state, long nominalEntries)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> current = state.getSketch();
        if (current != null) {
            return current;
        }
        return checkInput(() -> {
            int size = tableSize(nominalEntries);
            return new UnionAccumulator<>(
                    // Doubling instead of the default 8x growth uses up to 4x less memory for small and medium groups
                    new DoubleTupleSketch(Integer.numberOfTrailingZeros(size), ResizeFactor.X2.lg(), 1.0f, DoubleSummary.Mode.Sum),
                    size);
        });
    }

    @CombineFunction
    public static void combine(
            @AggregationState DoubleSummarySketchState state,
            @AggregationState DoubleSummarySketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(DoubleSummarySketchState state, UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(DoubleSummarySketchState state, UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> other)
    {
        if (other == null) {
            return;
        }
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        int size = Math.max(current.size(), other.size());
        if (current.union() == null || size > current.size()) {
            TupleSketch<DoubleSummary> first = DoubleSummarySketchStateSerializer.result(current).compact();
            TupleUnion<DoubleSummary> union = new TupleUnion<>(size, new DoubleSummarySetOperations(DoubleSummary.Mode.Sum));
            union.union(first);
            current.startUnion(union, size);
            current.addMergedEntries(first.getRetainedEntries());
        }
        TupleSketch<DoubleSummary> incoming = DoubleSummarySketchStateSerializer.result(other).compact();
        current.union().union(incoming);
        current.addMergedEntries(incoming.getRetainedEntries());
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState DoubleSummarySketchState state, BlockBuilder out)
    {
        DoubleSummarySketchStateSerializer.output(state, out);
    }
}
