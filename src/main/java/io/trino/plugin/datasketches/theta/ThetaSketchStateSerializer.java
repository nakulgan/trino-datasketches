package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.UpdatableThetaSketch;

import java.lang.foreign.MemorySegment;

public class ThetaSketchStateSerializer
        implements AccumulatorStateSerializer<ThetaSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(ThetaSketchState state, BlockBuilder out)
    {
        ThetaSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            CompactThetaSketch compact;
            if (sketch instanceof UpdatableThetaSketch) {
                compact = ((UpdatableThetaSketch) sketch).compact();
            }
            else {
                compact = (CompactThetaSketch) sketch;
            }
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(compact.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, ThetaSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            byte[] bytes = slice.getBytes();
            state.setSketch(CompactThetaSketch.heapify(MemorySegment.ofArray(bytes)));
        }
    }
}
