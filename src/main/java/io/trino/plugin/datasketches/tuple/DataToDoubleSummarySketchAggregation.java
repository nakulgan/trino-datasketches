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

import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_tuple_summary_sketch")
@Description("Creates a DoubleSummary tuple sketch from input data with a single double value per key (default: Sum mode)")
public final class DataToDoubleSummarySketchAggregation
{
    private static final int DEFAULT_LG_K = 12;
    static final DoubleSummarySketchStateSerializer SERIALIZER = new DoubleSummarySketchStateSerializer();

    private DataToDoubleSummarySketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = getOrCreate(state);
        ((DoubleTupleSketch) accumulator.sketch()).update(key.toStringUtf8(), value);
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = getOrCreate(state);
        ((DoubleTupleSketch) accumulator.sketch()).update(key, value);
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never after a merge
    private static UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> getOrCreate(DoubleSummarySketchState state)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> current = state.getSketch();
        return current != null ? current : accumulator(
                // Doubling instead of the default 8x growth uses up to 4x less memory for small and medium groups
                new DoubleTupleSketch(DEFAULT_LG_K, ResizeFactor.X2.lg(), 1.0f, DoubleSummary.Mode.Sum));
    }

    static UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator(TupleSketch<DoubleSummary> sketch)
    {
        return new UnionAccumulator<>(sketch, 1 << DEFAULT_LG_K);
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
        if (current.union() == null) {
            TupleSketch<DoubleSummary> first = current.sketch().compact();
            TupleUnion<DoubleSummary> union = new TupleUnion<>(current.size(), new DoubleSummarySetOperations(DoubleSummary.Mode.Sum));
            union.union(first);
            current.startUnion(union, current.size());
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
        SERIALIZER.serialize(state, out);
    }
}
