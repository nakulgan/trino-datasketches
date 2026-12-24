package io.trino.plugin.datasketches.state;

import io.trino.spi.function.GroupedAccumulatorState;

import java.util.Arrays;
import java.util.function.ToLongFunction;

/**
 * One sketch per group. Trino's generated grouped state cannot hold arbitrary object types
 * (it looks for an ObjectBigArray constructor taking the exact field type), so GROUP BY
 * requires this hand-written state.
 */
public abstract class GroupedSketchState<S>
        implements SketchState<S>, GroupedAccumulatorState
{
    private static final long INSTANCE_SIZE = 64;
    private static final int INITIAL_CAPACITY = 1024;

    private final ToLongFunction<S> sizeOf;
    private Object[] sketches = new Object[INITIAL_CAPACITY];
    private long[] sizes = new long[INITIAL_CAPACITY];
    private long sketchBytes;
    private int groupId;

    protected GroupedSketchState(ToLongFunction<S> sizeOf)
    {
        this.sizeOf = sizeOf;
    }

    @Override
    public void setGroupId(int groupId)
    {
        this.groupId = groupId;
    }

    @Override
    public void ensureCapacity(int size)
    {
        if (size > sketches.length) {
            int capacity = (int) Math.min(Integer.MAX_VALUE - 8, Math.max(size, sketches.length * 2L));
            sketches = Arrays.copyOf(sketches, capacity);
            sizes = Arrays.copyOf(sizes, capacity);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public S getSketch()
    {
        return (S) sketches[groupId];
    }

    @Override
    public void setSketch(S sketch)
    {
        long size = sketch == null ? 0 : sizeOf.applyAsLong(sketch);
        sketchBytes += size - sizes[groupId];
        sizes[groupId] = size;
        sketches[groupId] = sketch;
    }

    @Override
    public long getEstimatedSize()
    {
        return INSTANCE_SIZE + 16L * sketches.length + sketchBytes;
    }
}
