package io.trino.plugin.datasketches.tuple;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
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
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesCompactSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;

import static io.trino.spi.type.DoubleType.DOUBLE;

/**
 * Creates an ArrayOfDoubles tuple sketch from input data.
 * Each row provides a key (varchar or bigint) and one or more double values.
 */
@AggregationFunction("ds_tuple_doubles_sketch")
@Description("Creates an ArrayOfDoubles tuple sketch from input data with associated double values")
public final class DataToArrayOfDoublesSketchAggregation
{
    private static final int DEFAULT_NOMINAL_ENTRIES = 4096;

    private DataToArrayOfDoublesSketchAggregation() {}

    @InputFunction
    public static void inputVarcharWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.VARCHAR) Slice key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        ArrayOfDoublesUpdatableSketch sketch = getOrCreateSketch(state, DEFAULT_NOMINAL_ENTRIES, 1);
        sketch.update(key.toStringUtf8(), new double[] {value});
    }

    @InputFunction
    public static void inputBigintWithValue(
            @AggregationState ArrayOfDoublesSketchState state,
            @SqlType(StandardTypes.BIGINT) long key,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        ArrayOfDoublesUpdatableSketch sketch = getOrCreateSketch(state, DEFAULT_NOMINAL_ENTRIES, 1);
        sketch.update(key, new double[] {value});
    }

    private static ArrayOfDoublesUpdatableSketch getOrCreateSketch(
            ArrayOfDoublesSketchState state, int nominalEntries, int numValues)
    {
        ArrayOfDoublesSketch current = state.getSketch();
        if (current instanceof ArrayOfDoublesUpdatableSketch updatable) {
            return updatable;
        }
        // Either null or a compact sketch from deserialization
        ArrayOfDoublesUpdatableSketch sketch = new ArrayOfDoublesUpdatableSketchBuilder()
                .setNominalEntries(nominalEntries)
                .setNumberOfValues(numValues)
                .build();
        state.setSketch(sketch);
        return sketch;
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
