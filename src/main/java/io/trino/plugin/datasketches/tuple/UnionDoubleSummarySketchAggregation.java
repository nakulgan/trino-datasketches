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
import org.apache.datasketches.tuple.adouble.DoubleSummary;

@AggregationFunction("ds_tuple_summary_union")
@Description("Computes the union of DoubleSummary tuple sketches (default: Sum mode)")
public final class UnionDoubleSummarySketchAggregation
{
    private UnionDoubleSummarySketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithSize(state, value, DataToDoubleSummarySketchAggregation.DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputWithSize(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        DataToDoubleSummarySketchAggregation.merge(state, new UnionAccumulator<>(DoubleSummarySketchStateSerializer.fromSlice(value), DataToArrayOfDoublesSketchAggregation.tableSize(nominalEntries)));
    }

    @CombineFunction
    public static void combine(
            @AggregationState DoubleSummarySketchState state,
            @AggregationState DoubleSummarySketchState otherState)
    {
        DataToDoubleSummarySketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState DoubleSummarySketchState state, BlockBuilder out)
    {
        DoubleSummarySketchStateSerializer.output(state, out);
    }
}
