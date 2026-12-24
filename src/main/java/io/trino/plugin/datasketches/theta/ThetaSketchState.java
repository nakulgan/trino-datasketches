package io.trino.plugin.datasketches.theta;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

@AccumulatorStateMetadata(
        stateSerializerClass = ThetaSketchStateSerializer.class,
        stateFactoryClass = ThetaSketchStateFactory.class)
public interface ThetaSketchState
        extends SketchState<UnionAccumulator<ThetaSketch, ThetaUnion>> {}
