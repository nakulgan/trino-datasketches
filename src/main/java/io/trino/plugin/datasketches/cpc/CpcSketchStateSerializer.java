package io.trino.plugin.datasketches.cpc;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.cpc.CpcSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class CpcSketchStateSerializer
        implements AccumulatorStateSerializer<CpcSketchState>
{
    public static CpcSketch fromSlice(Slice value)
    {
        return checkInput(() -> CpcSketch.heapify(SketchValidation.cpc(value)));
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(CpcSketchState state, BlockBuilder out)
    {
        CpcSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, CpcSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : fromSlice(VARBINARY.getSlice(block, index)));
    }
}
