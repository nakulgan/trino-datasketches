package io.trino.plugin.datasketches.hll;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;

public class HllSketchStateFactory
        implements AccumulatorStateFactory<HllSketchState>
{
    @Override
    public HllSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public HllSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(UnionAccumulator<HllSketch, HllUnion> accumulator)
    {
        return 150L + (accumulator.union() == null
                ? accumulator.sketch().getUpdatableSerializationBytes()
                : accumulator.union().getUpdatableSerializationBytes());
    }

    public static class Single
            extends SingleSketchState<UnionAccumulator<HllSketch, HllUnion>>
            implements HllSketchState
    {
        public Single()
        {
            super(HllSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<UnionAccumulator<HllSketch, HllUnion>>
            implements HllSketchState
    {
        public Grouped()
        {
            super(HllSketchStateFactory::sizeOf);
        }
    }
}
