package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesCompactSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;

import java.lang.foreign.MemorySegment;

public class ArrayOfDoublesSketchStateSerializer
        implements AccumulatorStateSerializer<ArrayOfDoublesSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(ArrayOfDoublesSketchState state, BlockBuilder out)
    {
        ArrayOfDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            ArrayOfDoublesCompactSketch compact = sketch.compact();
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(compact.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, ArrayOfDoublesSketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            state.setSketch(ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(slice.getBytes())));
        }
    }
}
