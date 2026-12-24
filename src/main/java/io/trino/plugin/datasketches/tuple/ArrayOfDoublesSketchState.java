package io.trino.plugin.datasketches.tuple;

import io.trino.plugin.datasketches.state.SketchState;
import io.trino.plugin.datasketches.state.UnionAccumulator;
import io.trino.spi.function.AccumulatorStateMetadata;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;

@AccumulatorStateMetadata(
        stateSerializerClass = ArrayOfDoublesSketchStateSerializer.class,
        stateFactoryClass = ArrayOfDoublesSketchStateFactory.class)
public interface ArrayOfDoublesSketchState
        extends SketchState<UnionAccumulator<ArrayOfDoublesSketch, ArrayOfDoublesUnion>> {}
