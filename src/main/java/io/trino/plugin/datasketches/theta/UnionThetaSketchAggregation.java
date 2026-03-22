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

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_theta_union")
@Description("Computes the union of Theta sketches")
public final class UnionThetaSketchAggregation
{
    private UnionThetaSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ThetaSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        ThetaSketch incoming = CompactThetaSketch.heapify(MemorySegment.ofArray(value.getBytes()));
        ThetaSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        ThetaUnion union = ThetaSetOperation.builder().buildUnion();
        union.union(current);
        union.union(incoming);
        state.setSketch(union.getResult());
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
            CompactThetaSketch compact = (sketch instanceof CompactThetaSketch)
                    ? (CompactThetaSketch) sketch
                    : ((UpdatableThetaSketch) sketch).compact();
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(compact.toByteArray()));
        }
    }
}
