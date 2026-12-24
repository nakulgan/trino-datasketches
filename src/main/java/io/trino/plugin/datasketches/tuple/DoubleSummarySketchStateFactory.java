package io.trino.plugin.datasketches.tuple;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleUnion;
import org.apache.datasketches.tuple.adouble.DoubleSummary;

public class DoubleSummarySketchStateFactory
        implements AccumulatorStateFactory<DoubleSummarySketchState>
{
    @Override
    public DoubleSummarySketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public DoubleSummarySketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>> accumulator)
    {
        // Hash table slots (hash and reference), plus one DoubleSummary object per retained entry
        long entries = accumulator.union() == null
                ? accumulator.sketch().getRetainedEntries()
                : Math.min(2L * accumulator.size(), accumulator.mergedEntries());
        long slots = accumulator.union() == null
                ? UnionAccumulator.hashTableSlots(entries, accumulator.size(), 32, 2)
                : UnionAccumulator.hashTableSlots(entries, accumulator.size(), 128, 8);
        return 250L + 16 * slots + 32 * entries;
    }

    public static class Single
            extends SingleSketchState<UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>>>
            implements DoubleSummarySketchState
    {
        public Single()
        {
            super(DoubleSummarySketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<UnionAccumulator<TupleSketch<DoubleSummary>, TupleUnion<DoubleSummary>>>
            implements DoubleSummarySketchState
    {
        public Grouped()
        {
            super(DoubleSummarySketchStateFactory::sizeOf);
        }
    }
}
