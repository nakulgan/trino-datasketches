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
import org.apache.datasketches.tuple.adouble.DoubleSummarySetOperations;
import org.apache.datasketches.tuple.adouble.DoubleTupleSketch;

@AggregationFunction("ds_tuple_summary_sketch")
@Description("Creates a DoubleSummary tuple sketch from input data with a single double value per key (default: Sum mode)")
public final class DataToDoubleSummarySketchAggregation
{
    private static final int DEFAULT_LG_K = 12;

    private DataToDoubleSummarySketchAggregation() {}

    @InputFunction
    public static void inputVarchar(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        DoubleTupleSketch sketch = getOrCreate(state);
        sketch.update(key.toStringUtf8(), value);
    }

    @InputFunction
    public static void inputBigint(
            @AggregationState DoubleSummarySketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        DoubleTupleSketch sketch = getOrCreate(state);
        sketch.update(key, value);
    }

    private static DoubleTupleSketch getOrCreate(DoubleSummarySketchState state)
    {
        Object current = state.getSketchObject();
        if (current instanceof DoubleTupleSketch) {
            return (DoubleTupleSketch) current;
        }
        DoubleTupleSketch sketch = new DoubleTupleSketch(DEFAULT_LG_K, DoubleSummary.Mode.Sum);
        state.setSketchObject(sketch);
        return sketch;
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
        else if (sketchObj instanceof DoubleTupleSketch) {
            VarbinaryType.VARBINARY.writeSlice(out,
                    Slices.wrappedBuffer(((DoubleTupleSketch) sketchObj).compact().toByteArray()));
        }
        else {
            @SuppressWarnings("unchecked")
            TupleSketch<DoubleSummary> sketch = (TupleSketch<DoubleSummary>) sketchObj;
            VarbinaryType.VARBINARY.writeSlice(out, Slices.wrappedBuffer(sketch.toByteArray()));
        }
    }

    @SuppressWarnings("unchecked")
    private static TupleSketch<DoubleSummary> toTupleSketch(Object obj)
    {
        if (obj instanceof DoubleTupleSketch) {
            return ((DoubleTupleSketch) obj).compact();
        }
        return (TupleSketch<DoubleSummary>) obj;
    }
}
