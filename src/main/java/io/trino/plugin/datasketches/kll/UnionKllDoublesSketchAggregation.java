package io.trino.plugin.datasketches.kll;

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
import org.apache.datasketches.kll.KllDoublesSketch;

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_kll_union")
@Description("Computes the union of KLL doubles sketches")
public final class UnionKllDoublesSketchAggregation
{
    private UnionKllDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState KllDoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        KllDoublesSketch incoming = KllDoublesSketch.heapify(MemorySegment.ofArray(value.getBytes()));
        KllDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        current.merge(incoming);
    }

    @CombineFunction
    public static void combine(
            @AggregationState KllDoublesSketchState state,
            @AggregationState KllDoublesSketchState otherState)
    {
        KllDoublesSketch other = otherState.getSketch();
        if (other == null) {
            return;
        }
        KllDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        current.merge(other);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState KllDoublesSketchState state, BlockBuilder out)
    {
        KllDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }
}
