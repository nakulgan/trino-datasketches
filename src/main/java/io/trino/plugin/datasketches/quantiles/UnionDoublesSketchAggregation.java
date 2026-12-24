package io.trino.plugin.datasketches.quantiles;

import io.airlift.slice.Slice;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;

@AggregationFunction("ds_quantiles_union")
@Description("Computes the union of classic quantiles DoublesSketch objects")
public final class UnionDoublesSketchAggregation
{
    private UnionDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        DataToDoublesSketchAggregation.merge(state, DoublesSketchStateSerializer.fromSlice(value));
    }

    @CombineFunction
    public static void combine(
            @AggregationState DoublesSketchState state,
            @AggregationState DoublesSketchState otherState)
    {
        DataToDoublesSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState DoublesSketchState state, BlockBuilder out)
    {
        DataToDoublesSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
