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

@AggregationFunction("ds_cpc_union")
@Description("Computes the union of CPC sketches")
public final class UnionCpcSketchAggregation
{
    private static final int DEFAULT_LG_K = 11;

    private UnionCpcSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputWithK(
            @AggregationState CpcSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        CpcSketch incoming = CpcSketch.heapify(value.getBytes());
        CpcSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        CpcUnion union = new CpcUnion(Math.max((int) lgK, Math.max(current.getLgK(), incoming.getLgK())));
        union.update(current);
        union.update(incoming);
        state.setSketch(union.getResult());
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
        CpcUnion union = new CpcUnion(Math.max(current.getLgK(), other.getLgK()));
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
