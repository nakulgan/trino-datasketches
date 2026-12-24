package io.trino.plugin.datasketches.theta;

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

import static io.trino.plugin.datasketches.theta.DataToThetaSketchAggregation.DEFAULT_NOMINAL_ENTRIES;

@AggregationFunction("ds_theta_union")
@Description("Computes the union of Theta sketches")
public final class UnionThetaSketchAggregation
{
    private UnionThetaSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithSize(state, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputWithSize(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        DataToThetaSketchAggregation.merge(state, new UnionAccumulator<>(ThetaSketchStateSerializer.fromSlice(value), (int) nominalEntries));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ThetaSketchState state,
            @AggregationState ThetaSketchState otherState)
    {
        DataToThetaSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ThetaSketchState state, BlockBuilder out)
    {
        ThetaSketchStateSerializer.output(state, out);
    }
}
