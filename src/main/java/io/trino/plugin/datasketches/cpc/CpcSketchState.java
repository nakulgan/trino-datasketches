package io.trino.plugin.datasketches.cpc;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.cpc.CpcSketch;

@AccumulatorStateMetadata(
        stateSerializerClass = CpcSketchStateSerializer.class,
        stateFactoryClass = CpcSketchStateFactory.class)
public interface CpcSketchState
        extends SketchState<CpcSketch> {}
