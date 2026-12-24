package io.trino.plugin.datasketches.frequencies;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.function.AccumulatorStateMetadata;

@AccumulatorStateMetadata(
        stateSerializerClass = FrequencyStringsSketchStateSerializer.class,
        stateFactoryClass = FrequencyStringsSketchStateFactory.class)
public interface FrequencyStringsSketchState
        extends SketchState<FrequencyAccumulator> {}
