package io.trino.plugin.datasketches.tuple;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

public class ArrayOfDoublesSketchStateFactory
        implements AccumulatorStateFactory<ArrayOfDoublesSketchState>
{
    @Override
    public ArrayOfDoublesSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public ArrayOfDoublesSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion> accumulator)
    {
        if (accumulator.union() == null) {
            return 150L + accumulator.sketch().getCurrentBytes();
        }
        // The union does not expose its size: a hash table with a key and its values per slot
        return 150L + accumulator.entryBytes() * UnionAccumulator.hashTableSlots(accumulator.mergedEntries(), accumulator.size(), 128, 8);
    }

    public static class Single
            extends SingleSketchState<UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion>>
            implements ArrayOfDoublesSketchState
    {
        public Single()
        {
            super(ArrayOfDoublesSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion>>
            implements ArrayOfDoublesSketchState
    {
        public Grouped()
        {
            super(ArrayOfDoublesSketchStateFactory::sizeOf);
        }
    }
}
