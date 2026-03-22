package io.trino.plugin.datasketches.quantiles;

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
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;
import org.apache.datasketches.quantiles.QuantilesDoublesUnion;

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_quantiles_union")
@Description("Computes the union of classic quantiles DoublesSketch objects")
public final class UnionDoublesSketchAggregation
{
    private UnionDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState DoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        QuantilesDoublesSketch incoming = QuantilesDoublesSketch.heapify(MemorySegment.ofArray(value.getBytes()));
        QuantilesDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        QuantilesDoublesUnion union = QuantilesDoublesUnion.builder()
                .setMaxK(Math.max(current.getK(), incoming.getK()))
                .build();
        union.union(current);
        union.union(incoming);
        state.setSketch(union.getResult());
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
