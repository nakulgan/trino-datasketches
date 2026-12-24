package io.trino.plugin.datasketches.state;

import java.util.function.ToLongFunction;

public abstract class SingleSketchState<S>
        implements SketchState<S>
{
    private static final long INSTANCE_SIZE = 32;

    private final ToLongFunction<S> sizeOf;
    private S sketch;

    protected SingleSketchState(ToLongFunction<S> sizeOf)
    {
        this.sizeOf = sizeOf;
    }

    @Override
    public S getSketch()
    {
        return sketch;
    }

    @Override
    public void setSketch(S sketch)
    {
        this.sketch = sketch;
    }

    @Override
    public long getEstimatedSize()
    {
        return INSTANCE_SIZE + (sketch == null ? 0 : sizeOf.applyAsLong(sketch));
    }
}
