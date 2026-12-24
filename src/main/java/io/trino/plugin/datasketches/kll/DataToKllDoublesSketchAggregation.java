package io.trino.plugin.datasketches.kll;

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.kll.KllDoublesSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_kll_sketch")
@Description("Creates a KLL doubles sketch from input data for quantile estimation")
public final class DataToKllDoublesSketchAggregation
{
    private static final int DEFAULT_K = 200;
    static final KllDoublesSketchStateSerializer SERIALIZER = new KllDoublesSketchStateSerializer();

    private DataToKllDoublesSketchAggregation() {}

    @InputFunction
    public static void inputDouble(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithK(state, value, DEFAULT_K);
    }

    @InputFunction
    public static void inputDoubleWithK(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        KllDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = checkInput(() -> KllDoublesSketch.newHeapInstance((int) k));
        }
        sketch.update(value);
        state.setSketch(sketch);
    }

    @InputFunction
    public static void inputReal(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.REAL) long value)
    {
        inputDouble(state, Float.intBitsToFloat((int) value));
    }

    @InputFunction
    public static void inputRealWithK(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.REAL) long value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        inputDoubleWithK(state, Float.intBitsToFloat((int) value), k);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputDouble(state, (double) value);
    }

    @InputFunction
    public static void inputBigintWithK(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        inputDoubleWithK(state, (double) value, k);
    }

    @CombineFunction
    public static void combine(
            @AggregationState KllDoublesSketchState state,
            @AggregationState KllDoublesSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(KllDoublesSketchState state, KllDoublesSketch other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(KllDoublesSketchState state, KllDoublesSketch other)
    {
        if (other == null) {
            return;
        }
        KllDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        current.merge(other);
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState KllDoublesSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
