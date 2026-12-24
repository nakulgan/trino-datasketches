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

@AggregationFunction("ds_freq_sketch_weighted")
@Description("Creates a frequent items sketch that adds up a weight per item instead of counting rows")
public final class DataToWeightedFrequencyStringsSketchAggregation
{
    private DataToWeightedFrequencyStringsSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState FrequencyStringsSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.BIGINT) long weight)
    {
        DataToFrequencyStringsSketchAggregation.update(state, value, weight, DataToFrequencyStringsSketchAggregation.DEFAULT_MAX_MAP_SIZE);
    }

    @InputFunction
    public static void inputWithSize(
            @AggregationState FrequencyStringsSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.BIGINT) long weight,
            @SqlType(StandardTypes.INTEGER) long maxMapSize)
    {
        DataToFrequencyStringsSketchAggregation.update(state, value, weight, maxMapSize);
    }

    @CombineFunction
    public static void combine(
            @AggregationState FrequencyStringsSketchState state,
            @AggregationState FrequencyStringsSketchState otherState)
    {
        DataToFrequencyStringsSketchAggregation.merge(state, otherState.getSketch());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState FrequencyStringsSketchState state, BlockBuilder out)
    {
        DataToFrequencyStringsSketchAggregation.SERIALIZER.serialize(state, out);
    }
}
