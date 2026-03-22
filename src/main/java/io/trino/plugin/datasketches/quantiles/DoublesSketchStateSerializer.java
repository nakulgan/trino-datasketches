package io.trino.plugin.datasketches.quantiles;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;

import java.lang.foreign.MemorySegment;

public class DoublesSketchStateSerializer
        implements AccumulatorStateSerializer<DoublesSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(DoublesSketchState state, BlockBuilder out)
    {
        QuantilesDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, DoublesSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            state.setSketch(QuantilesDoublesSketch.heapify(MemorySegment.ofArray(slice.getBytes())));
        }
    }
}
