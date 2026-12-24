package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

/**
 * Intermediate format: nominal entries (int), then the compact sketch. This never leaves
 * Trino; {@link #output} writes the plain, portable sketch.
 */
public class ThetaSketchStateSerializer
        implements AccumulatorStateSerializer<ThetaSketchState>
{
    public static ThetaSketch fromSlice(Slice value)
    {
        return checkInput(() -> ThetaSketch.heapify(MemorySegment.ofArray(SketchValidation.theta(value))));
    }

    static ThetaSketch result(UnionAccumulator<ThetaSketch, ThetaUnion> accumulator)
    {
        return accumulator.union() == null ? accumulator.sketch() : accumulator.union().getResult();
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(ThetaSketchState state, BlockBuilder out)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
            return;
        }
        byte[] sketch = result(accumulator).compact().toByteArray();
        Slice slice = Slices.allocate(Integer.BYTES + sketch.length);
        slice.setInt(0, accumulator.size());
        slice.setBytes(Integer.BYTES, sketch);
        VARBINARY.writeSlice(out, slice);
    }

    @Override
    public void deserialize(Block block, int index, ThetaSketchState state)
    {
        if (block.isNull(index)) {
            state.setSketch(null);
            return;
        }
        Slice slice = VARBINARY.getSlice(block, index);
        ThetaSketch sketch = fromSlice(slice.slice(Integer.BYTES, slice.length() - Integer.BYTES));
        state.setSketch(new UnionAccumulator<>(sketch, slice.getInt(0)));
    }

    static void output(ThetaSketchState state, BlockBuilder out)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(result(accumulator).compact().toByteArray()));
        }
    }
}
