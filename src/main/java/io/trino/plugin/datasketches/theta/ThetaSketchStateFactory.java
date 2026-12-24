package io.trino.plugin.datasketches.theta;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

public class ThetaSketchStateFactory
        implements AccumulatorStateFactory<ThetaSketchState>
{
    @Override
    public ThetaSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public ThetaSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(UnionAccumulator<ThetaSketch, ThetaUnion> accumulator)
    {
        return 150L + (accumulator.union() == null
                ? accumulator.sketch().getCurrentBytes()
                : accumulator.union().getCurrentBytes());
    }

    public static class Single
            extends SingleSketchState<UnionAccumulator<ThetaSketch, ThetaUnion>>
            implements ThetaSketchState
    {
        public Single()
        {
            super(ThetaSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<UnionAccumulator<ThetaSketch, ThetaUnion>>
            implements ThetaSketchState
    {
        public Grouped()
        {
            super(ThetaSketchStateFactory::sizeOf);
        }
    }
}
