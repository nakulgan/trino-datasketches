package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class ArrayOfDoublesSketchStateSerializer
        implements AccumulatorStateSerializer<ArrayOfDoublesSketchState>
{
    public static ArrayOfDoublesSketch fromSlice(Slice value)
    {
        return checkInput(() -> ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(SketchValidation.tupleDoubles(value))));
    }

    static ArrayOfDoublesSketch result(UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator)
    {
        return accumulator.union() == null ? accumulator.sketch() : accumulator.union().getResult();
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(ArrayOfDoublesSketchState state, BlockBuilder out)
    {
        UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(result(accumulator).compact().toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, ArrayOfDoublesSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : DataToArrayOfDoublesSketchAggregation.accumulator(fromSlice(VARBINARY.getSlice(block, index))));
    }
}
