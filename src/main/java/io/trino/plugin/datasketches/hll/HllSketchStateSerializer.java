package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.hll.HllSketch;

public class HllSketchStateSerializer
        implements AccumulatorStateSerializer<HllSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(HllSketchState state, BlockBuilder out)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            Slice bytes = Slices.wrappedBuffer(sketch.toCompactByteArray());
            VarbinaryType.VARBINARY.writeSlice(out, bytes);
        }
    }

    @Override
    public void deserialize(Block block, int index, HllSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            state.setSketch(HllSketch.heapify(slice.getBytes()));
        }
    }
}
