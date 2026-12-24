package io.trino.plugin.datasketches.req;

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

@AggregationFunction("ds_req_union")
@Description("Computes the union of REQ sketches")
public final class UnionReqSketchAggregation
{
    private UnionReqSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ReqSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        DataToReqSketchAggregation.merge(state, ReqSketchStateSerializer.fromSlice(value));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ReqSketchState state,
            @AggregationState ReqSketchState otherState)
    {
        DataToReqSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ReqSketchState state, BlockBuilder out)
    {
        DataToReqSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
