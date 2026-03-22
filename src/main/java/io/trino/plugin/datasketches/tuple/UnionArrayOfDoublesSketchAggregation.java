package io.trino.plugin.datasketches.tuple;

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
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_tuple_doubles_union")
@Description("Computes the union of ArrayOfDoubles tuple sketches")
public final class UnionArrayOfDoublesSketchAggregation
{
    private UnionArrayOfDoublesSketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        ArrayOfDoublesSketch incoming = ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(value.getBytes()));
        ArrayOfDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(incoming);
            return;
        }
        ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                .setNumberOfValues(current.getNumValues())
                .buildUnion();
        union.union(current);
        union.union(incoming);
        state.setSketch(union.getResult());
    }

    @CombineFunction
    public static void combine(
            @AggregationState ArrayOfDoublesSketchState state,
            @AggregationState ArrayOfDoublesSketchState otherState)
    {
        ArrayOfDoublesSketch other = otherState.getSketch();
        if (other == null) {
            return;
        }
        ArrayOfDoublesSketch current = state.getSketch();
        if (current == null) {
            state.setSketch(other);
            return;
        }
        ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder()
                .setNumberOfValues(current.getNumValues())
                .buildUnion();
        union.union(current);
        union.union(other);
        state.setSketch(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState ArrayOfDoublesSketchState state, BlockBuilder out)
    {
        ArrayOfDoublesSketch sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
        }
        else {
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.compact().toByteArray()));
        }
    }
}
