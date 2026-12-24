package io.trino.plugin.datasketches.hll;

import io.airlift.slice.Slice;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_hll_sketch")
@Description("Creates an HLL sketch from input data")
public final class DataToHllSketchAggregation
{
    private static final int DEFAULT_LG_K = 12;
    static final HllSketchStateSerializer SERIALIZER = new HllSketchStateSerializer();

    private DataToHllSketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value)
    {
        inputVarcharWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputVarcharWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        UnionAccumulator<HllSketch, HllUnion> accumulator = getOrCreate(state, (int) lgK);
        accumulator.sketch().update(value.getBytes());
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputBigintWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputBigintWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        UnionAccumulator<HllSketch, HllUnion> accumulator = getOrCreate(state, (int) lgK);
        accumulator.sketch().update(value);
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputDouble(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithK(state, value, DEFAULT_LG_K);
    }

    @InputFunction
    public static void inputDoubleWithK(
            @AggregationState HllSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long lgK)
    {
        UnionAccumulator<HllSketch, HllUnion> accumulator = getOrCreate(state, (int) lgK);
        accumulator.sketch().update(value);
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never after a merge
    private static UnionAccumulator<HllSketch, HllUnion> getOrCreate(HllSketchState state, int lgK)
    {
        UnionAccumulator<HllSketch, HllUnion> current = state.getSketch();
        return current != null ? current : accumulator(checkInput(() -> new HllSketch(lgK)));
    }

    static UnionAccumulator<HllSketch, HllUnion> accumulator(HllSketch sketch)
    {
        return new UnionAccumulator<>(sketch, sketch.getLgConfigK());
    }

    @CombineFunction
    public static void combine(
            @AggregationState HllSketchState state,
            @AggregationState HllSketchState otherState)
    {
        merge(state, otherState.getSketch(), 0);
    }

    static void merge(HllSketchState state, UnionAccumulator<HllSketch, HllUnion> other, int minLgK)
    {
        runChecked(() -> mergeUnchecked(state, other, minLgK));
    }

    private static void mergeUnchecked(HllSketchState state, UnionAccumulator<HllSketch, HllUnion> other, int minLgK)
    {
        if (other == null) {
            return;
        }
        UnionAccumulator<HllSketch, HllUnion> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        int lgK = Math.max(minLgK, Math.max(current.size(), other.size()));
        if (current.union() == null || lgK > current.size()) {
            HllUnion union = new HllUnion(lgK);
            union.update(HllSketchStateSerializer.result(current));
            current.startUnion(union, lgK);
        }
        current.union().update(HllSketchStateSerializer.result(other));
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState HllSketchState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
