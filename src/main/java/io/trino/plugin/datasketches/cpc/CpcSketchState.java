package io.trino.plugin.datasketches.cpc;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.cpc.CpcSketch;

@AccumulatorStateMetadata(stateSerializerClass = CpcSketchStateSerializer.class)
public interface CpcSketchState
        extends AccumulatorState
{
    CpcSketch getSketch();

    void setSketch(CpcSketch sketch);
}
