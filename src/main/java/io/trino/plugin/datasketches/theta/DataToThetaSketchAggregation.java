package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.VarbinaryType;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;

@AggregationFunction("ds_theta_sketch")
@Description("Creates a Theta sketch from input data")
public final class DataToThetaSketchAggregation
{
    private static final int DEFAULT_NOMINAL_ENTRIES = 4096;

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
        getOrCreateUpdateSketch(state, (int) nominalEntries).update(value.toStringUtf8());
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
        getOrCreateUpdateSketch(state, (int) nominalEntries).update(value);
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
        getOrCreateUpdateSketch(state, (int) nominalEntries).update(value);
    }

    private static UpdatableThetaSketch getOrCreateUpdateSketch(ThetaSketchState state, int nominalEntries)
    {
        ThetaSketch current = state.getSketch();
        if (current instanceof UpdatableThetaSketch) {
            return (UpdatableThetaSketch) current;
        }
        // Either null or a CompactThetaSketch from deserialization.
        // In normal Trino execution, input() and combine() don't interleave,
        // so this branch only applies on the first call.
        UpdatableThetaSketch sketch = UpdatableThetaSketch.builder()
                .setNominalEntries(nominalEntries)
                .build();
        state.setSketch(sketch);
        return sketch;
    }

    @CombineFunction
    public static void combine(
            @AggregationState ThetaSketchState state,
            @AggregationState ThetaSketchState otherState)
    {
        ThetaSketch other = otherState.getSketch();
        if (other == null) {
            return;
        }
        ThetaSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        ThetaUnion union = ThetaSetOperation.builder().buildUnion();
        union.union(current);
        union.union(other);
        state.setSketch(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ThetaSketchState state, BlockBuilder out)
    {
        ThetaSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            CompactThetaSketch compact;
            if (sketch instanceof UpdatableThetaSketch) {
                compact = ((UpdatableThetaSketch) sketch).compact();
            }
            else {
                compact = (CompactThetaSketch) sketch;
            }
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(compact.toByteArray()));
        }
    }
}
