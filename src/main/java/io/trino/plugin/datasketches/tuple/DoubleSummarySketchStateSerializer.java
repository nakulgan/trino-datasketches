package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.tuple.CompactTupleSketch;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;
import org.apache.datasketches.tuple.adouble.DoubleTupleSketch;

import java.lang.foreign.MemorySegment;

public class DoubleSummarySketchStateSerializer
        implements AccumulatorStateSerializer<DoubleSummarySketchState>
{
    private static final DoubleSummaryDeserializer DESERIALIZER = new DoubleSummaryDeserializer();

    @Override
    public Type getSerializedType()
    {
        return VarbinaryType.VARBINARY;
    }

    @Override
    public void serialize(DoubleSummarySketchState state, BlockBuilder out)
    {
        Object sketchObj = state.getSketchObject();
        if (sketchObj == null) {
            out.appendNull();
        }
        else if (sketchObj instanceof DoubleTupleSketch) {
            VarbinaryType.VARBINARY.writeSlice(out,
                    Slices.wrappedBuffer(((DoubleTupleSketch) sketchObj).compact().toByteArray()));
        }
        else {
            @SuppressWarnings("unchecked")
            TupleSketch<DoubleSummary> sketch = (TupleSketch<DoubleSummary>) sketchObj;
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, DoubleSummarySketchState state)
    {
        if (!block.isNull(index)) {
            Slice slice = VarbinaryType.VARBINARY.getSlice(block, index);
            TupleSketch<DoubleSummary> sketch = TupleSketch.heapifySketch(
                    MemorySegment.ofArray(slice.getBytes()), DESERIALIZER);
            state.setSketchObject(sketch);
        }
    }
}
