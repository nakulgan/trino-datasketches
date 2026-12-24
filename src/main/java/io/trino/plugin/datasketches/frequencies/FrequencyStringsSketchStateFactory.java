package io.trino.plugin.datasketches.frequencies;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.spi.function.AccumulatorStateFactory;

public class FrequencyStringsSketchStateFactory
        implements AccumulatorStateFactory<FrequencyStringsSketchState>
{
    @Override
    public FrequencyStringsSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public FrequencyStringsSketchState createGroupedState()
    {
        return new Grouped();
    }

    public static class Single
            extends SingleSketchState<FrequencyAccumulator>
            implements FrequencyStringsSketchState
    {
        public Single()
        {
            super(FrequencyAccumulator::estimatedBytes);
        }
    }

    public static class Grouped
            extends GroupedSketchState<FrequencyAccumulator>
            implements FrequencyStringsSketchState
    {
        public Grouped()
        {
            super(FrequencyAccumulator::estimatedBytes);
        }
    }
}
