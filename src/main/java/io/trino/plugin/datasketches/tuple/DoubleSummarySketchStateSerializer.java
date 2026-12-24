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
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(result(accumulator).compact().toByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, DoubleSummarySketchState state)
    {
        state.setSketch(block.isNull(index) ? null : DataToDoubleSummarySketchAggregation.accumulator(fromSlice(VARBINARY.getSlice(block, index))));
    }
}
