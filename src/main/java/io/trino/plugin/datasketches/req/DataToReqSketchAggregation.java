package io.trino.plugin.datasketches.req;

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.req.ReqSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_req_sketch")
@Description("Creates a REQ (relative error quantiles) sketch from input data, for very accurate extreme percentiles")
public final class DataToReqSketchAggregation
{
    private static final int DEFAULT_K = 12;
    static final ReqSketchStateSerializer SERIALIZER = new ReqSketchStateSerializer();

    private DataToReqSketchAggregation() {}

    // Trino coerces REAL and all integer types to DOUBLE
    @InputFunction
    public static void input(
            @AggregationState ReqSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputWithK(state, value, DEFAULT_K);
    }

    @InputFunction
    public static void inputWithK(
            @AggregationState ReqSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        inputWithKAndAccuracy(state, value, k, true);
    }

    @InputFunction
    public static void inputWithKAndAccuracy(
            @AggregationState ReqSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long k,
            @SqlType(StandardTypes.BOOLEAN) boolean highRankAccuracy)
    {
        ReqSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = checkInput(() -> ReqSketch.builder().setK((int) k).setHighRankAccuracy(highRankAccuracy).build());
        }
        sketch.update((float) value);
        state.setSketch(sketch);
    }

    @CombineFunction
    public static void combine(
            @AggregationState ReqSketchState state,
            @AggregationState ReqSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(ReqSketchState state, ReqSketch other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(ReqSketchState state, ReqSketch other)
    {
        if (other == null) {
            return;
        }
        ReqSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        current.merge(other);
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ReqSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
