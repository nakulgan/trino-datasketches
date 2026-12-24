package io.trino.plugin.datasketches.quantiles;

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantiles.QuantilesDoublesUnion;
import org.apache.datasketches.quantiles.UpdatableQuantilesDoublesSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_quantiles_sketch")
@Description("Creates a classic quantiles DoublesSketch from input data")
public final class DataToDoublesSketchAggregation
{
    private static final int DEFAULT_K = 128;
    static final DoublesSketchStateSerializer SERIALIZER = new DoublesSketchStateSerializer();

    private DataToDoublesSketchAggregation() {}

    @InputFunction
    public static void inputDouble(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithK(state, value, DEFAULT_K);
    }

    @InputFunction
    public static void inputDoubleWithK(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        // Input is only ever applied to sketches created here, never to deserialized ones
        UpdatableQuantilesDoublesSketch sketch = (UpdatableQuantilesDoublesSketch) state.getSketch();
        if (sketch == null) {
            sketch = checkInput(() -> QuantilesDoublesSketch.builder().setK((int) k).build());
        }
        sketch.update(value);
        state.setSketch(sketch);
    }

    @InputFunction
    public static void inputReal(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.REAL) long value)
    {
        inputDouble(state, Float.intBitsToFloat((int) value));
    }

    @InputFunction
    public static void inputRealWithK(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.REAL) long value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        inputDoubleWithK(state, Float.intBitsToFloat((int) value), k);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputDouble(state, (double) value);
    }

    @InputFunction
    public static void inputBigintWithK(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long k)
    {
        inputDoubleWithK(state, (double) value, k);
    }

    @CombineFunction
    public static void combine(
            @AggregationState DoublesSketchState state,
            @AggregationState DoublesSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(DoublesSketchState state, QuantilesDoublesSketch other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(DoublesSketchState state, QuantilesDoublesSketch other)
    {
        if (other == null) {
            return;
        }
        QuantilesDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        QuantilesDoublesUnion union = QuantilesDoublesUnion.builder()
                .setMaxK(Math.max(current.getK(), other.getK()))
                .build();
        union.union(current);
        union.union(other);
        state.setSketch(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState DoublesSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
