package io.trino.plugin.datasketches.quantiles;

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;

@AccumulatorStateMetadata(stateSerializerClass = DoublesSketchStateSerializer.class)
public interface DoublesSketchState
        extends AccumulatorState
{
    QuantilesDoublesSketch getSketch();

    void setSketch(QuantilesDoublesSketch sketch);
}
