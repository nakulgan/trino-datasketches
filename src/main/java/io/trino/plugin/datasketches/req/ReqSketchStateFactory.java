package io.trino.plugin.datasketches.req;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.req.ReqSketch;

public class ReqSketchStateFactory
        implements AccumulatorStateFactory<ReqSketchState>
{
    @Override
    public ReqSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public ReqSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(ReqSketch sketch)
    {
        // Buffers are allocated ahead of the items they hold, starting with room for 12 * K floats
        return Math.max(300L + 48L * sketch.getK(), 500L + 3L * sketch.getSerializedSizeBytes());
    }

    public static class Single
            extends SingleSketchState<ReqSketch>
            implements ReqSketchState
    {
        public Single()
        {
            super(ReqSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<ReqSketch>
            implements ReqSketchState
    {
        public Grouped()
        {
            super(ReqSketchStateFactory::sizeOf);
        }
    }
}
