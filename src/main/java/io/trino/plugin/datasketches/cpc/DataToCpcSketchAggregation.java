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
import org.apache.datasketches.cpc.CpcSketch;
import org.apache.datasketches.cpc.CpcUnion;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_cpc_sketch")
@Description("Creates a CPC sketch from input data")
public final class DataToCpcSketchAggregation
{
    private static final int DEFAULT_LG_K = 11;
    static final CpcSketchStateSerializer SERIALIZER = new CpcSketchStateSerializer();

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
            sketch = checkInput(() -> new CpcSketch((int) lgK));
        }
        sketch.update(value.getBytes());
        state.setSketch(sketch);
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
            sketch = checkInput(() -> new CpcSketch((int) lgK));
        }
        sketch.update(value);
        state.setSketch(sketch);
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
            sketch = checkInput(() -> new CpcSketch((int) lgK));
        }
        sketch.update(value);
        state.setSketch(sketch);
    }

    @CombineFunction
    public static void combine(
            @AggregationState CpcSketchState state,
            @AggregationState CpcSketchState otherState)
    {
        merge(state, otherState.getSketch(), 0);
    }

    static void merge(CpcSketchState state, CpcSketch other, int minLgK)
    {
        runChecked(() -> mergeUnchecked(state, other, minLgK));
    }

    private static void mergeUnchecked(CpcSketchState state, CpcSketch other, int minLgK)
    {
        if (other == null) {
            return;
        }
        CpcSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        int lgK = Math.max(minLgK, Math.max(current.getLgK(), other.getLgK()));
        CpcUnion union = new CpcUnion(lgK);
        union.update(current);
        union.update(other);
        state.setSketch(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState CpcSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
