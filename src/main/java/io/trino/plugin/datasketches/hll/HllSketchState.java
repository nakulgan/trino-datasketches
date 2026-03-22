package io.trino.plugin.datasketches.hll;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.hll.HllSketch;

@AccumulatorStateMetadata(stateSerializerClass = HllSketchStateSerializer.class)
public interface HllSketchState
        extends AccumulatorState
{
    HllSketch getSketch();

    void setSketch(HllSketch sketch);
}
