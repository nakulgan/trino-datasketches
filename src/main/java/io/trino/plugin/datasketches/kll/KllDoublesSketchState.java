package io.trino.plugin.datasketches.kll;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.kll.KllDoublesSketch;

@AccumulatorStateMetadata(stateSerializerClass = KllDoublesSketchStateSerializer.class)
public interface KllDoublesSketchState
        extends AccumulatorState
{
    KllDoublesSketch getSketch();

    void setSketch(KllDoublesSketch sketch);
}
