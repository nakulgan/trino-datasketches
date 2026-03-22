package io.trino.plugin.datasketches.frequencies;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import java.lang.foreign.MemorySegment;

public class FrequencyStringsSketchStateSerializer
        implements AccumulatorStateSerializer<FrequencyStringsSketchState>
{
    private static final ArrayOfStringsSerDe SERDE = new ArrayOfStringsSerDe();

    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(FrequencyStringsSketchState state, BlockBuilder out)
    {
        FrequentItemsSketch<String> sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray(SERDE)));
        }
    }

    @Override
    public void deserialize(Block block, int index, FrequencyStringsSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            state.setSketch(FrequentItemsSketch.getInstance(MemorySegment.ofArray(slice.getBytes()), SERDE));
        }
    }
}
