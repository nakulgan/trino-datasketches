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
import org.apache.datasketches.theta.ThetaIntersection;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

import static io.trino.plugin.datasketches.SketchErrors.runChecked;
import static io.trino.plugin.datasketches.theta.DataToThetaSketchAggregation.DEFAULT_NOMINAL_ENTRIES;

@AggregationFunction("ds_theta_intersect")
@Description("Computes the intersection of Theta sketches")
public final class IntersectThetaSketchAggregation
{
    private IntersectThetaSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        intersect(state, new UnionAccumulator<>(ThetaSketchStateSerializer.fromSlice(value), DEFAULT_NOMINAL_ENTRIES));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ThetaSketchState state,
            @AggregationState ThetaSketchState otherState)
    {
        intersect(state, otherState.getSketch());
    }

    // Nominal entries are irrelevant here: an intersection never grows beyond its inputs
    private static void intersect(ThetaSketchState state, UnionAccumulator<ThetaSketch, ThetaUnion> other)
    {
        runChecked(() -> intersectUnchecked(state, other));
    }

    private static void intersectUnchecked(ThetaSketchState state, UnionAccumulator<ThetaSketch, ThetaUnion> other)
    {
        if (other == null) {
            return;
        }
        UnionAccumulator<ThetaSketch, ThetaUnion> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        ThetaIntersection intersection = ThetaSetOperation.builder().buildIntersection();
        intersection.intersect(current.sketch());
        intersection.intersect(other.sketch());
        state.setSketch(new UnionAccumulator<>(intersection.getResult(), current.size()));
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ThetaSketchState state, BlockBuilder out)
    {
        ThetaSketchStateSerializer.output(state, out);
    }
}
