package io.trino.plugin.datasketches.theta;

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
import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;

import static io.trino.plugin.datasketches.SketchErrors.checkInput;
import static io.trino.plugin.datasketches.SketchErrors.runChecked;

@AggregationFunction("ds_theta_sketch")
@Description("Creates a Theta sketch from input data")
public final class DataToThetaSketchAggregation
{
    static final int DEFAULT_NOMINAL_ENTRIES = 4096;

    private DataToThetaSketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value)
    {
        inputVarcharWithSize(state, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputVarcharWithSize(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> accumulator = getOrCreate(state, (int) nominalEntries);
        ((UpdatableThetaSketch) accumulator.sketch()).update(value.getBytes());
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.BIGINT) long value)
    {
        inputBigintWithSize(state, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputBigintWithSize(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> accumulator = getOrCreate(state, (int) nominalEntries);
        ((UpdatableThetaSketch) accumulator.sketch()).update(value);
        state.setSketch(accumulator);
    }

    @InputFunction
    public static void inputDouble(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        inputDoubleWithSize(state, value, DEFAULT_NOMINAL_ENTRIES);
    }

    @InputFunction
    public static void inputDoubleWithSize(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.DOUBLE) double value,
            @SqlType(StandardTypes.INTEGER) long nominalEntries)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> accumulator = getOrCreate(state, (int) nominalEntries);
        ((UpdatableThetaSketch) accumulator.sketch()).update(value);
        state.setSketch(accumulator);
    }

    // Input is only ever applied to sketches created here, never to deserialized (compact) ones
    private static UnionAccumulator<ThetaSketch, ThetaUnion> getOrCreate(ThetaSketchState state, int nominalEntries)
    {
        UnionAccumulator<ThetaSketch, ThetaUnion> current = state.getSketch();
        if (current != null) {
            return current;
        }
        return checkInput(() -> new UnionAccumulator<>(
                // Doubling instead of the default 8x growth uses up to 4x less memory for small and medium groups
                UpdatableThetaSketch.builder().setNominalEntries(nominalEntries).setResizeFactor(ResizeFactor.X2).build(),
                nominalEntries));
    }

    @CombineFunction
    public static void combine(
            @AggregationState ThetaSketchState state,
            @AggregationState ThetaSketchState otherState)
    {
        merge(state, otherState.getSketch());
    }

    static void merge(ThetaSketchState state, UnionAccumulator<ThetaSketch, ThetaUnion> other)
    {
        runChecked(() -> mergeUnchecked(state, other));
    }

    private static void mergeUnchecked(ThetaSketchState state, UnionAccumulator<ThetaSketch, ThetaUnion> other)
    {
        if (other == null) {
            return;
        }
        UnionAccumulator<ThetaSketch, ThetaUnion> current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        int nominalEntries = Math.max(current.size(), other.size());
        if (current.union() == null || nominalEntries > current.size()) {
            ThetaUnion union = ThetaSetOperation.builder()
                    .setNominalEntries(nominalEntries)
                    .setResizeFactor(ResizeFactor.X2)
                    .buildUnion();
            union.union(ThetaSketchStateSerializer.result(current));
            current.startUnion(union, nominalEntries);
        }
        current.union().union(ThetaSketchStateSerializer.result(other));
        state.setSketch(current);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ThetaSketchState state, BlockBuilder out)
    {
        ThetaSketchStateSerializer.output(state, out);
    }
}
