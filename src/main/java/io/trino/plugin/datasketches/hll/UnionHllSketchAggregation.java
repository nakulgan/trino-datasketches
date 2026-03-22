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

@AggregationFunction("ds_hll_union")
@Description("Computes the union of HLL sketches")
public final class UnionHllSketchAggregation
{
    private static final int DEFAULT_LG_K = 12;

    private UnionHllSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        inputWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        HllSketch incoming = HllSketch.heapify(value.getBytes());
        HllSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        HllUnion union = new HllUnion(Math.max((int) lgK, Math.max(current.getLgConfigK(), incoming.getLgConfigK())));
        union.update(current);
        union.update(incoming);
        state.setSketch(union.getResult(TgtHllType.HLL_4));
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
