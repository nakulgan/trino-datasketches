package io.trino.plugin.datasketches.req;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.req.ReqSketch;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class ReqSketchStateSerializer
        implements AccumulatorStateSerializer<ReqSketchState>
{
    public static ReqSketch fromSlice(Slice value)
    {
        return checkInput(() -> ReqSketch.heapify(MemorySegment.ofArray(SketchValidation.req(value))));
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(ReqSketchState state, BlockBuilder out)
    {
        ReqSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, ReqSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : fromSlice(VARBINARY.getSlice(block, index)));
    }
}
