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
import org.apache.datasketches.tuple.CompactTupleSketch;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleUnion;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;
import org.apache.datasketches.tuple.adouble.DoubleSummarySetOperations;

import java.lang.foreign.MemorySegment;

@AggregationFunction("ds_tuple_summary_union")
@Description("Computes the union of DoubleSummary tuple sketches (default: Sum mode)")
public final class UnionDoubleSummarySketchAggregation
{
    private static final DoubleSummaryDeserializer DESERIALIZER = new DoubleSummaryDeserializer();

    private UnionDoubleSummarySketchAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARBINARY) Slice value)
    {
        TupleSketch<DoubleSummary> incoming = TupleSketch.heapifySketch(
                MemorySegment.ofArray(value.getBytes()), DESERIALIZER);
        Object current = state.getSketchObject();
        if (current == null) {
            state.setSketchObject(incoming);
            return;
        }
        TupleUnion<DoubleSummary> union = new TupleUnion<>(
                new DoubleSummarySetOperations(DoubleSummary.Mode.Sum));
        union.union(toTupleSketch(current));
        union.union(incoming);
        state.setSketchObject(union.getResult());
    }

    @SuppressWarnings("unchecked")
    @CombineFunction
    public static void combine(
            @AggregationState DoubleSummarySketchState state,
            @AggregationState DoubleSummarySketchState otherState)
    {
        Object other = otherState.getSketchObject();
        if (other == null) {
            return;
        }
        Object current = state.getSketchObject();
        if (current == null) {
            state.setSketchObject(other);
            return;
        }
        TupleUnion<DoubleSummary> union = new TupleUnion<>(
                new DoubleSummarySetOperations(DoubleSummary.Mode.Sum));
        union.union(toTupleSketch(current));
        union.union(toTupleSketch(other));
        state.setSketchObject(union.getResult());
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState DoubleSummarySketchState state, BlockBuilder out)
    {
        Object sketchObj = state.getSketchObject();
        if (sketchObj == null) {
            out.appendNull();
        }
        else {
            TupleSketch<DoubleSummary> sketch = toTupleSketch(sketchObj);
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @SuppressWarnings("unchecked")
    private static TupleSketch<DoubleSummary> toTupleSketch(Object obj)
    {
        if (obj instanceof org.apache.datasketches.tuple.adouble.DoubleTupleSketch dts) {
            return dts.compact();
        }
        return (TupleSketch<DoubleSummary>) obj;
    }
}
