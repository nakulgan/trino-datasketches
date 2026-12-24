package io.trino.plugin.datasketches.frequencies;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.datasketches.SketchValidation;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import java.lang.foreign.MemorySegment;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class FrequencyStringsSketchStateSerializer
        implements AccumulatorStateSerializer<FrequencyStringsSketchState>
{
    private static final ArrayOfStringsSerDe SERDE = new ArrayOfStringsSerDe();

    public static FrequentItemsSketch<String> fromSlice(Slice value)
    {
        return checkInput(() -> FrequentItemsSketch.getInstance(MemorySegment.ofArray(SketchValidation.frequencies(value)), SERDE));
    }

    static FrequencyAccumulator accumulator(Slice value)
    {
        FrequencyAccumulator accumulator = new FrequencyAccumulator(fromSlice(value));
        accumulator.addItems(accumulator.sketch().getNumActiveItems(), value.length());
        return accumulator;
    }

    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(FrequencyStringsSketchState state, BlockBuilder out)
    {
        FrequencyAccumulator accumulator = state.getSketch();
        if (accumulator == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(accumulator.sketch().toByteArray(SERDE)));
        }
    }

    @Override
    public void deserialize(Block block, int index, FrequencyStringsSketchState state)
    {
        state.setSketch(block.isNull(index) ? null : accumulator(VARBINARY.getSlice(block, index)));
    }
}
