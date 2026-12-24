package io.trino.plugin.datasketches.quantiles;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;

public class DoublesSketchStateFactory
        implements AccumulatorStateFactory<DoublesSketchState>
{
    @Override
    public DoublesSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public DoublesSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(QuantilesDoublesSketch sketch)
    {
        return 100L + sketch.getCurrentUpdatableSerializedSizeBytes();
    }

    public static class Single
            extends SingleSketchState<QuantilesDoublesSketch>
            implements DoublesSketchState
    {
        public Single()
        {
            super(DoublesSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<QuantilesDoublesSketch>
            implements DoublesSketchState
    {
        public Grouped()
        {
            super(DoublesSketchStateFactory::sizeOf);
        }
    }
}
