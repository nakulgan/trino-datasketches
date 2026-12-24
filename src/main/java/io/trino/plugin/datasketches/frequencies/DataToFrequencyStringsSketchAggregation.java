package io.trino.plugin.datasketches.frequencies;

import io.airlift.slice.Slice;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.frequencies.FrequentItemsSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_freq_sketch")
@Description("Creates a frequent items sketch from input string data")
public final class DataToFrequencyStringsSketchAggregation
{
    static final int DEFAULT_MAX_MAP_SIZE = 64;
    static final FrequencyStringsSketchStateSerializer SERIALIZER = new FrequencyStringsSketchStateSerializer();

    private DataToFrequencyStringsSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState FrequencyStringsSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value)
    {
        inputWithSize(state, value, DEFAULT_MAX_MAP_SIZE);
    }

    @InputFunction
    public static void inputWithSize(
            @AggregationState FrequencyStringsSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.INTEGER) long maxMapSize)
    {
        update(state, value, 1, maxMapSize);
    }

    static void update(FrequencyStringsSketchState state, Slice value, long weight, long maxMapSize)
    {
        FrequencyAccumulator current = state.getSketch();
        FrequencyAccumulator accumulator = current != null ? current
                : checkInput(() -> new FrequencyAccumulator(new FrequentItemsSketch<>((int) maxMapSize)));
        runChecked(() -> {
            Math.addExact(accumulator.sketch().getStreamLength(), weight);
            accumulator.sketch().update(value.toStringUtf8(), weight);
        });
        accumulator.addItems(1, value.length());
        state.setSketch(accumulator);
    }

    @CombineFunction
    public static void combine(
            @AggregationState FrequencyStringsSketchState state,
            @AggregationState FrequencyStringsSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(FrequencyStringsSketchState state, FrequencyAccumulator other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(FrequencyStringsSketchState state, FrequencyAccumulator other)
    {
        if (other == null) {
            return;
        }
        FrequencyAccumulator current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        // The result keeps the map size of the sketch merged into, so merge into the larger one
        if (other.sketch().getMaximumMapCapacity() > current.sketch().getMaximumMapCapacity()) {
            other.merge(current);
            current = other;
        }
        else {
            current.merge(other);
        }
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState FrequencyStringsSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
