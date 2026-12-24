package io.trino.plugin.datasketches.kll;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.kll.KllDoublesSketch;

@AccumulatorStateMetadata(
        stateSerializerClass = KllDoublesSketchStateSerializer.class,
        stateFactoryClass = KllDoublesSketchStateFactory.class)
public interface KllDoublesSketchState
        extends SketchState<KllDoublesSketch> {}
