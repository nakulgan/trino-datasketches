package io.trino.plugin.datasketches.cpc;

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
import org.apache.datasketches.cpc.CpcSketch;
import org.apache.datasketches.cpc.CpcUnion;

@AggregationFunction("ds_cpc_sketch")
@Description("Creates a CPC sketch from input data")
public final class DataToCpcSketchAggregation
{
    private static final int DEFAULT_LG_K = 11;

    private DataToCpcSketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value)
    {
        inputVarcharWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputVarcharWithK(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        CpcSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new CpcSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value.toStringUtf8());
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputBigintWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputBigintWithK(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        CpcSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new CpcSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value);
    }

    @InputFunction
    public static void inputDouble(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputDoubleWithK(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        CpcSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new CpcSketch((int) lgK);
            state.setSketch(sketch);
        }
        sketch.update(value);
    }

    @CombineFunction
    public static void combine(
            @AggregationState CpcSketchState state,
            @AggregationState CpcSketchState otherState)
    {
        CpcSketch other = otherState.getSketch();
        if (other == null) {
            return;
        }
        CpcSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        CpcUnion union = new CpcUnion(current.getLgK());
        union.update(current);
        union.update(other);
        state.setSketch(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState CpcSketchState state, BlockBuilder out)
    {
        CpcSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }
}
