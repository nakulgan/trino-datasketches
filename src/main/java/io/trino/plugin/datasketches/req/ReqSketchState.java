package io.trino.plugin.datasketches.req;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.req.ReqSketch;

@AccumulatorStateMetadata(
        stateSerializerClass = ReqSketchStateSerializer.class,
        stateFactoryClass = ReqSketchStateFactory.class)
public interface ReqSketchState
        extends SketchState<ReqSketch> {}
