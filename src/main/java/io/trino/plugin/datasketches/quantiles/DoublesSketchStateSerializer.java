package io.trino.plugin.datasketches.quantiles;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class DoublesSketchStateSerializer
        implements AccumulatorStateSerializer<DoublesSketchState>
{
    public static QuantilesDoublesSketch fromSlice(Slice value)
    {
        return checkInput(() -> QuantilesDoublesSketch.heapify(MemorySegment.ofArray(value.getBytes())));
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(DoublesSketchState state, BlockBuilder out)
    {
        QuantilesDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, DoublesSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : fromSlice(VARBINARY.getSlice(block, index)));
    }
}
