package io.trino.plugin.datasketches.hll;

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

@AggregationFunction("ds_hll_union")
@Description("Computes the union of HLL sketches")
public final class UnionHllSketchAggregation
{
    private static final int DEFAULT_LG_K = 12;

    private UnionHllSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        DataToHllSketchAggregation.merge(state, DataToHllSketchAggregation.accumulator(HllSketchStateSerializer.fromSlice(value)), (int) lgK);
    }

    @CombineFunction
    public static void combine(
            @AggregationState HllSketchState state,
            @AggregationState HllSketchState otherState)
    {
        DataToHllSketchAggregation.merge(state, otherState.getSketch(), 0);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState HllSketchState state, BlockBuilder out)
    {
        DataToHllSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
