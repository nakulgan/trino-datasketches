package io.trino.plugin.datasketches.quantiles;

import io.airlift.slice.Slices;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantiles.QuantilesDoublesUnion;
import org.apache.datasketches.quantiles.UpdatableQuantilesDoublesSketch;

@AggregationFunction("ds_quantiles_sketch")
@Description("Creates a classic quantiles DoublesSketch from input data")
public final class DataToDoublesSketchAggregation
{
    private static final int DEFAULT_K = 128;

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
        QuantilesDoublesSketch sketch = state.getSketch();
        if (sketch instanceof UpdatableQuantilesDoublesSketch updatable) {
            updatable.update(value);
            return;
        }
        // Either null or a non-updatable sketch from deserialization
        UpdatableQuantilesDoublesSketch updatable = QuantilesDoublesSketch.builder()
                .setK((int) k)
                .build();
        updatable.update(value);
        state.setSketch(updatable);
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
        QuantilesDoublesSketch other = otherState.getSketch();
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
        QuantilesDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }
}
