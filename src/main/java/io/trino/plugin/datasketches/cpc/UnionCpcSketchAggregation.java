package io.trino.plugin.datasketches.cpc;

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

@AggregationFunction("ds_cpc_union")
@Description("Computes the union of CPC sketches")
public final class UnionCpcSketchAggregation
{
    private static final int DEFAULT_LG_K = 11;

    private UnionCpcSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputWithK(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        DataToCpcSketchAggregation.merge(state, CpcSketchStateSerializer.fromSlice(value), (int) lgK);
    }

    @CombineFunction
    public static void combine(
            @AggregationState CpcSketchState state,
            @AggregationState CpcSketchState otherState)
    {
        DataToCpcSketchAggregation.merge(state, otherState.getSketch(), 0);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState CpcSketchState state, BlockBuilder out)
    {
        DataToCpcSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
