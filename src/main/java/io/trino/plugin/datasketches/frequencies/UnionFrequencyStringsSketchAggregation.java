package io.trino.plugin.datasketches.frequencies;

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
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_freq_union")
@Description("Computes the union of frequent items string sketches")
public final class UnionFrequencyStringsSketchAggregation
{
    private static final ArrayOfStringsSerDe SERDE = new ArrayOfStringsSerDe();

    private UnionFrequencyStringsSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState FrequencyStringsSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        FrequentItemsSketch<String> incoming = FrequentItemsSketch.getInstance(
                MemorySegment.ofArray(value.getBytes()), SERDE);
        FrequentItemsSketch<String> current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        current.merge(incoming);
    }

    @CombineFunction
    public static void combine(
            @AggregationState FrequencyStringsSketchState state,
            @AggregationState FrequencyStringsSketchState otherState)
    {
        FrequentItemsSketch<String> other = otherState.getSketch();
        if (other == null) {
            return;
        }
        FrequentItemsSketch<String> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        current.merge(other);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState FrequencyStringsSketchState state, BlockBuilder out)
    {
        FrequentItemsSketch<String> sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray(SERDE)));
        }
    }
}
