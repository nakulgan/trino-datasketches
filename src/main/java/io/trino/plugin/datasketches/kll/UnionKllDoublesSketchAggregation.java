package io.trino.plugin.datasketches.kll;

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

@AggregationFunction("ds_kll_union")
@Description("Computes the union of KLL doubles sketches")
public final class UnionKllDoublesSketchAggregation
{
    private UnionKllDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        DataToKllDoublesSketchAggregation.merge(state, KllDoublesSketchStateSerializer.fromSlice(value));
    }

    @CombineFunction
    public static void combine(
            @AggregationState KllDoublesSketchState state,
            @AggregationState KllDoublesSketchState otherState)
    {
        DataToKllDoublesSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState KllDoublesSketchState state, BlockBuilder out)
    {
        DataToKllDoublesSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
