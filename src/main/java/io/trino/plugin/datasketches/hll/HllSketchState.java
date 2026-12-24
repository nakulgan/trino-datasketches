package io.trino.plugin.datasketches.hll;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;

@AccumulatorStateMetadata(
        stateSerializerClass = HllSketchStateSerializer.class,
        stateFactoryClass = HllSketchStateFactory.class)
public interface HllSketchState
        extends SketchState<UnionAccumulator<HllSketch, HllUnion>> {}
