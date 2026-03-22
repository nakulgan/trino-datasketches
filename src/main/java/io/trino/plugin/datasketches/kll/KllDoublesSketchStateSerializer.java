package io.trino.plugin.datasketches.kll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.kll.KllDoublesSketch;

import java.lang.foreign.MemorySegment;

public class KllDoublesSketchStateSerializer
        implements AccumulatorStateSerializer<KllDoublesSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(KllDoublesSketchState state, BlockBuilder out)
    {
        KllDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, KllDoublesSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            state.setSketch(KllDoublesSketch.heapify(MemorySegment.ofArray(slice.getBytes())));
        }
    }
}
