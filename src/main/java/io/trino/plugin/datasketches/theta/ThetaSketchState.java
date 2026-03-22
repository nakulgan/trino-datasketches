package io.trino.plugin.datasketches.theta;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.theta.ThetaSketch;

@AccumulatorStateMetadata(stateSerializerClass = ThetaSketchStateSerializer.class)
public interface ThetaSketchState
        extends AccumulatorState
{
    ThetaSketch getSketch();

    void setSketch(ThetaSketch sketch);
}
