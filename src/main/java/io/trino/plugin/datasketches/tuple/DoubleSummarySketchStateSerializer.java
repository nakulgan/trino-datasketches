package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleUnion;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

/**
 * Intermediate format: nominal entries (int), then the compact sketch. This never leaves
 * Trino; {@link #output} writes the plain, portable sketch.
 */
public class DoubleSummarySketchStateSerializer
        implements AccumulatorStateSerializer<DoubleSummarySketchState>
{
    private static final DoubleSummaryDeserializer DESERIALIZER = new DoubleSummaryDeserializer();

    public static TupleSketch<DoubleSummary> fromSlice(Slice value)
    {
        return checkInput(() -> TupleSketch.heapifySketch(MemorySegment.ofArray(SketchValidation.tupleSummary(value)), DESERIALIZER));
    }

    static TupleSketch<DoubleSummary> result(UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator)
    {
        return accumulator.union() == null ? accumulator.sketch() : accumulator.union().getResult();
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(DoubleSummarySketchState state, BlockBuilder out)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            byte[] sketch = result(accumulator).compact().toByteArray();
            Slice slice = Slices.allocate(Integer.BYTES + sketch.length);
            slice.setInt(0, accumulator.size());
            slice.setBytes(Integer.BYTES, sketch);
            VARBINARY.writeSlice(out, slice);
        }
    }

    @Override
    public void deserialize(Block block, int index, DoubleSummarySketchState state)
    {
        if (block.isNull(index)) {
            state.setSketch(null);
            return;
        }
        Slice slice = VARBINARY.getSlice(block, index);
        state.setSketch(new UnionAccumulator<>(fromSlice(slice.slice(Integer.BYTES, slice.length() - Integer.BYTES)), slice.getInt(0)));
    }

    static void output(DoubleSummarySketchState state, BlockBuilder out)
    {
        UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(result(accumulator).compact().toByteArray()));
        }
    }
}
