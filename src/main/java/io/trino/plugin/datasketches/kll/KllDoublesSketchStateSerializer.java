package io.trino.plugin.datasketches.kll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.kll.KllDoublesSketch;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class KllDoublesSketchStateSerializer
        implements AccumulatorStateSerializer<KllDoublesSketchState>
{
    public static KllDoublesSketch fromSlice(Slice value)
    {
        return checkInput(() -> SketchValidation.checkRetained(
                KllDoublesSketch.heapify(MemorySegment.ofArray(SketchValidation.kll(value))), value));
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(KllDoublesSketchState state, BlockBuilder out)
    {
        KllDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, KllDoublesSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : fromSlice(VARBINARY.getSlice(block, index)));
    }
}
