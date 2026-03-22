package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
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
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;
import org.apache.datasketches.hll.TgtHllType;

@AggregationFunction("ds_hll_sketch")
@Description("Creates an HLL sketch from input data")
public final class DataToHllSketchAggregation
{
    private static final int DEFAULT_LG_K = 12;

    private DataToHllSketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value)
    {
        inputVarcharWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputVarcharWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new HllSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value.toStringUtf8());
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputBigintWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputBigintWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new HllSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value);
    }

    @InputFunction
    public static void inputDouble(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputDoubleWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new HllSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value);
    }

    @CombineFunction
    public static void combine(
            @AggregationState HllSketchState state,
            @AggregationState HllSketchState otherState)
    {
        HllSketch other = otherState.getSketch();
        if (other == null) {
            return;
        }
        HllSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        HllUnion union = new HllUnion(Math.max(current.getLgConfigK(), other.getLgConfigK()));
        union.update(current);
        union.update(other);
        state.setSketch(union.getResult(TgtHllType.HLL_4));
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState HllSketchState state, BlockBuilder out)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toCompactByteArray()));
        }
    }
}
