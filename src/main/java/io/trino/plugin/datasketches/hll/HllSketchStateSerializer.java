package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;
import org.apache.datasketches.hll.TgtHllType;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class HllSketchStateSerializer
        implements AccumulatorStateSerializer<HllSketchState>
{
    public static HllSketch fromSlice(Slice value)
    {
        return checkInput(() -> HllSketch.heapify(SketchValidation.hll(value)));
    }

    static HllSketch result(UnionAccumulator<HllSketch, HllUnion> accumulator)
    {
        return accumulator.union() == null ? accumulator.sketch() : accumulator.union().getResult(TgtHllType.HLL_4);
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(HllSketchState state, BlockBuilder out)
    {
        UnionAccumulator<HllSketch, HllUnion> accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(result(accumulator).toCompactByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, HllSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : DataToHllSketchAggregation.accumulator(fromSlice(VARBINARY.getSlice(block, index))));
    }
}
