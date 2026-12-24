package io.trino.plugin.datasketches.cpc;

import io.trino.plugin.datasketches.state.GroupedSketchState;
import io.trino.plugin.datasketches.state.SingleSketchState;
import io.trino.spi.function.AccumulatorStateFactory;
import org.apache.datasketches.cpc.CpcSketch;

public class CpcSketchStateFactory
        implements AccumulatorStateFactory<CpcSketchState>
{
    @Override
    public CpcSketchState createSingleState()
    {
        return new Single();
    }

    @Override
    public CpcSketchState createGroupedState()
    {
        return new Grouped();
    }

    private static long sizeOf(CpcSketch sketch)
    {
        // CPC does not expose its heap size: small sketches hold ~4 bytes per distinct value, capped by the maximum size for K
        return 256L + 2 * (long) Math.min(CpcSketch.getMaxSerializedBytes(sketch.getLgK()), 4 * sketch.getEstimate());
    }

    public static class Single
            extends SingleSketchState<CpcSketch>
            implements CpcSketchState
    {
        public Single()
        {
            super(CpcSketchStateFactory::sizeOf);
        }
    }

    public static class Grouped
            extends GroupedSketchState<CpcSketch>
            implements CpcSketchState
    {
        public Grouped()
        {
            super(CpcSketchStateFactory::sizeOf);
        }
    }
}
