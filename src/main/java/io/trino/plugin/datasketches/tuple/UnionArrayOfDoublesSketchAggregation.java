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

@AggregationFunction("ds_tuple_doubles_union")
@Description("Computes the union of ArrayOfDoubles tuple sketches")
public final class UnionArrayOfDoublesSketchAggregation
{
    private UnionArrayOfDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithSize(state, value, DataToArrayOfDoublesSketchAggregation.DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputWithSize(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        DataToArrayOfDoublesSketchAggregation.merge(state, new UnionAccumulator<>(ArrayOfDoublesSketchStateSerializer.fromSlice(value), DataToArrayOfDoublesSketchAggregation.tableSize(nominalEntries)));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ArrayOfDoublesSketchState state,
            @AggregationState ArrayOfDoublesSketchState otherState)
    {
        DataToArrayOfDoublesSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ArrayOfDoublesSketchState state, BlockBuilder out)
    {
        ArrayOfDoublesSketchStateSerializer.output(state, out);
    }
}
