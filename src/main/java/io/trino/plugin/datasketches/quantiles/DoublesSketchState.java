package io.trino.plugin.datasketches.quantiles;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.quantiles.QuantilesDoublesSketch;

@AccumulatorStateMetadata(
        stateSerializerClass = DoublesSketchStateSerializer.class,
        stateFactoryClass = DoublesSketchStateFactory.class)
public interface DoublesSketchState
        extends SketchState<QuantilesDoublesSketch> {}
