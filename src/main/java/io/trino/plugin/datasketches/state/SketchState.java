package io.trino.plugin.datasketches.state;

import io.trino.spi.function.AccumulatorState;

/**
 * Accumulator state holding one live sketch object.
 * <p>
 * Sketches are mutable and grow in place. Always call {@link #setSketch} after mutating
 * a sketch, even when it is the same instance, so that memory accounting stays accurate.
 */
public interface SketchState<S>
        extends AccumulatorState
{
    S getSketch();

    void setSketch(S sketch);
}
