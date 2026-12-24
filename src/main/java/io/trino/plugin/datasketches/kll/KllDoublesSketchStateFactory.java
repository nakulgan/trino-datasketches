package io.trino.plugin.datasketches.kll;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.kll.KllDoublesSketch;

public class KllDoublesSketchStateFactory
        implements AccumulatorStateFactory<KllDoublesSketchState>
{
    @Override
    public KllDoublesSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public KllDoublesSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(KllDoublesSketch sketch)
    {
        // A new sketch allocates room for K items up front
        return 200L + Math.max(8L * sketch.getK(), sketch.getSerializedSizeBytes());
    }

    public static class Single
            extends SingleSketchState<KllDoublesSketch>
            implements KllDoublesSketchState
    {
        public Single()
        {
            super(KllDoublesSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<KllDoublesSketch>
            implements KllDoublesSketchState
    {
        public Grouped()
        {
            super(KllDoublesSketchStateFactory::sizeOf);
        }
    }
}
